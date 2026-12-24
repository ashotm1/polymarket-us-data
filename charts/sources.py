"""Where a chart's prices come from. Both sources give the same Book (YES best bid and ask over time,
plus the stretches without a price), and the websocket also Trades, so the drawing does not care which.

Minute history, data/raw/price_history/<sport>/<YYYY-MM of the start>/<slug>.json.gz: one point a
minute, longPrice = the YES (long) ask and shortPrice = the NO ask, so the YES bid is 1 - shortPrice. A
point stamped T is the book at the end of its minute, T + 60 (against the recorded websocket book, after
a 3c+ move both asks match it at T + 60 s in 92% of points and at T in 0.3%), so it is drawn at T + 60.
A whole-number point (1/0) carries no price: the market was paused, or settled when the file ends on it.
A crossed minute (long + short < 1) has no clean price either. No sizes, no volume.

Websocket, data/derived/ws/{book,trades}/<YYYY-MM-DD>/<HH>.parquet (UTC hours, built by
recorder/ws_to_parquet.py): every book message (YES best bid and ask with their sizes) and every trade
(YES price, quantity, taker side), from 2026-10-17 10:00 UTC, for tennis, table tennis, esports and
efootball. The book is kept at its last state in each second so a chart of hours stays light; every
trade is kept. The hour files go by write time, not by the hour in their name (recorder/storage.py): a file
holds the end of the hour before, and after a stalled flush much more (on 2026-10-21 the 23:00 file holds
arrivals from 17:27 and the 18:00-22:00 files do not exist). So the files are picked by the arrival times
(`recv`) their Parquet statistics hold, and a stretch no file covers for over GAP_S (laptop asleep, or not
built yet) is shown as a gap. Until 2026-11-22 files were picked by name, and a missing name drew as a gap
even when a later file held those messages.

The up/down markets (charts/pick.py) are recorded in a tree of their own, read the same way, over their window and a
minute on each side. Before the recorder kept them (2026-12-24) there is no book, only the fills of the exchange's tape
(`tape`), whose taker side is then unknown. `index` is the price they settle on, second by second.

The minute history always loads whole (listing to settlement); the websocket loads from `pre` hours
before the start (None: from the listing, or the recorder's first hour).
"""
import glob
import gzip
import json
import math
import os
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from charts.pick import DATA, WS_FROM, Market, root
from orderbook import tree
from polymarket import updown

type Gap = tuple[float, float, str]   # (from, to) unix seconds, label
GAP_S = 60.0                          # s no file covers before it is drawn as a gap
EDGE = 60.0                           # s shown on each side of an up/down market's window


@dataclass
class Book:
    time: np.ndarray              # datetime64[ms], UTC
    bid: np.ndarray               # YES best bid, NaN = none
    ask: np.ndarray               # YES best ask, NaN = none
    bid_qty: np.ndarray | None = None
    ask_qty: np.ndarray | None = None
    gaps: list[Gap] = field(default_factory=list)


@dataclass
class Trades:
    time: np.ndarray              # datetime64[ms], UTC
    price: np.ndarray             # YES price
    qty: np.ndarray               # contracts
    taker_yes: np.ndarray         # True = the taker bought YES (the long side)
    known: np.ndarray | None = None   # False = the taker's side is unknown; None = all known


@dataclass
class Index:
    """The price an up/down market settles on, and the one to beat."""
    time: np.ndarray              # datetime64[ms], UTC
    price: np.ndarray
    target: float


def minute_path(m: Market, data: str = DATA) -> str:
    month = datetime.fromtimestamp(m.start, timezone.utc).strftime("%Y-%m")
    return os.path.join(data, "raw", "price_history", m.sport.replace(" ", "_"), month, m.slug + ".json.gz")


def minute(m: Market, data: str = DATA) -> Book:
    path = minute_path(m, data)
    if not os.path.exists(path):
        raise LookupError(f"no minute history for {m.slug}")
    pts = json.load(gzip.open(path))["history"]
    if not pts:
        raise LookupError(f"empty minute history for {m.slug}")
    t = np.array([p["timestamp"] for p in pts], dtype=float) + 60       # the end of each point's minute
    bid, ask = np.full(len(pts), np.nan), np.full(len(pts), np.nan)
    kind = []                                   # per point: "" (clean), "whole", "crossed"
    for i, p in enumerate(pts):
        a, s = p["longPrice"], p["shortPrice"]
        if isinstance(a, int) or isinstance(s, int):
            kind.append("whole")
        elif a + s < 1:
            kind.append("crossed")
        else:
            kind.append("")
            bid[i], ask[i] = 1 - s, a
    gaps: list[Gap] = []
    i = 0
    while i < len(kind):
        if not kind[i]:
            i += 1
            continue
        j = i
        while j + 1 < len(kind) and kind[j + 1] == kind[i]:
            j += 1
        label = "crossed" if kind[i] == "crossed" else "settled (1/0)" if j == len(kind) - 1 else "paused (1/0)"
        gaps.append((t[i], t[j] + 60, label))
        i = j + 1
    return Book((t * 1000).astype("datetime64[ms]"), bid, ask, gaps=gaps)


def book_spans(data: str, t0: float, t1: float) -> list[tuple[str, float, float]]:
    """The ws book files holding arrivals from t0 to t1, with the first and last arrival (`recv`) each holds, from
    the Parquet statistics (orderbook.tree.spans)."""
    return tree.spans(os.path.join(data, "derived", "ws", "book"), t0, t1)


def uncovered(spans: list[tuple[float, float]], t0: float, t1: float) -> list[Gap]:
    """Stretches of [t0, t1] longer than GAP_S that no span covers."""
    gaps: list[Gap] = []
    at = t0
    for lo, hi in sorted(spans):
        if lo - at > GAP_S:
            gaps.append((at, min(lo, t1), "no recording"))
        at = max(at, hi)
    if t1 - at > GAP_S:
        gaps.append((at, t1, "no recording"))
    return gaps


def ws(m: Market, hours: float = 6.0, pre: float | None = 1.0, data: str = DATA) -> tuple[Book, Trades]:
    """From `pre` hours before the start (None: from the listing) to the settlement (at most `hours`
    after the start, and now); an up/down market over its window."""
    data = root(m.slug, data)
    if m.window:
        t0, t1 = m.start - EDGE, min(m.closed + EDGE, time.time())
    else:
        t0 = m.start - pre * 3600 if pre is not None else max((m.listed or m.start) - 3600, WS_FROM)
        t1 = min(m.closed + 300 if m.closed > m.start else math.inf, m.start + hours * 3600, time.time())
    books, trades = [], []
    spans = book_spans(data, t0, t1)
    for bpath, _, _ in spans:
        books.append(pq.read_table(bpath, columns=["time", "best_bid", "best_ask", "bid_qty", "ask_qty"],
                                   filters=[("slug", "==", m.slug)]))
        tpath = bpath.replace(os.path.join("ws", "book"), os.path.join("ws", "trades"))
        if os.path.exists(tpath):
            trades.append(pq.read_table(tpath, columns=["time", "price", "qty", "taker_side"],
                                        filters=[("slug", "==", m.slug)]))
    gaps = uncovered([(lo, hi) for _, lo, hi in spans], t0, t1)
    rows = [b for b in books if b.num_rows]
    if not rows:
        raise LookupError(f"no websocket data for {m.slug}")
    b = {k: np.concatenate([r[k].to_numpy(zero_copy_only=False) for r in rows])
         for k in ("time", "best_bid", "best_ask", "bid_qty", "ask_qty")}
    order = np.argsort(b["time"], kind="stable")
    b = {k: v[order].astype(float) if k != "time" else v[order].astype("datetime64[ms]") for k, v in b.items()}
    lo, hi = np.datetime64(int(t0 * 1000), "ms"), np.datetime64(int(t1 * 1000), "ms")
    keep = (b["time"] >= lo) & (b["time"] <= hi)
    secs = b["time"].astype("datetime64[s]")
    last = np.r_[secs[1:] != secs[:-1], True] & keep          # the last message in each second
    book = Book(b["time"][last], b["best_bid"][last], b["best_ask"][last], b["bid_qty"][last], b["ask_qty"][last],
                gaps)
    trs = [t for t in trades if t.num_rows]
    if trs:
        tt = {k: np.concatenate([t[k].to_numpy(zero_copy_only=False) for t in trs])
              for k in ("time", "price", "qty")}
        side = np.concatenate([pc.equal(t["taker_side"], "BUY").to_numpy(zero_copy_only=False) for t in trs])
        tm = tt["time"].astype("datetime64[ms]")
        k = (tm >= lo) & (tm <= hi)
        tr = Trades(tm[k], tt["price"][k].astype(float), tt["qty"][k].astype(float), side[k].astype(bool))
    else:
        tr = Trades(np.array([], "datetime64[ms]"), np.array([]), np.array([]), np.array([], bool))
    return book, tr


def tape(m: Market, data: str = DATA) -> tuple[Book, Trades]:
    """An up/down window's fills from the exchange's tape (derive/updown.py), without a book."""
    w = updown.parse(m.slug)
    if w is None:
        raise LookupError(f"{m.slug} is not an up/down market")
    day = datetime.fromtimestamp(updown.at(w.asset, "1d", w.start).end, updown.NEW_YORK).strftime("%Y-%m-%d")
    path = os.path.join(root(m.slug, data), "derived", "fills", day + ".parquet")
    t = pq.read_table(path, columns=["t", "price", "qty", "taker"], filters=[("slug", "==", m.slug)]) \
        if os.path.exists(path) else None
    if t is None or not t.num_rows:
        raise LookupError(f"no fills for {m.slug}")
    taker = t["taker"].to_numpy()
    none = np.array([])
    return Book(np.array([], "datetime64[ms]"), none, none), Trades(
        (t["t"].to_numpy() * 1000).astype("datetime64[ms]"), t["price"].to_numpy().astype(float),
        t["qty"].to_numpy().astype(float), taker > 0, taker != 0)


def index(m: Market, data: str = DATA) -> Index | None:
    """The price an up/down market settles on over its window, None where its days are not downloaded."""
    w = updown.parse(m.slug)
    if w is None:
        return None
    t0, t1 = w.start - EDGE, w.end + EDGE
    days = np.arange(t0 // 86400, t1 // 86400 + 1) * 86400
    paths = [os.path.join(root(m.slug, data), "derived", "prices", w.asset,
                          datetime.fromtimestamp(d, timezone.utc).strftime("%Y-%m-%d") + ".parquet") for d in days]
    parts = [pq.read_table(p, columns=["t", "close"], filters=[("t", ">=", int(t0)), ("t", "<=", int(t1))])
             for p in paths if os.path.exists(p)]
    if not any(p.num_rows for p in parts):
        return None
    t = pa.concat_tables(parts)
    return Index((t["t"].to_numpy() * 1000).astype("datetime64[ms]"), t["close"].to_numpy().astype(float), m.target)
