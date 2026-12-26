"""Replay pages: a market's order book and trades as they happened, opened frozen at one moment.

A case is one market and one moment (an entry of the user's, or a moment a rule picked). Its data, from shortly
before the match to its end:
- every book message (the exchange's `time`, not our arrival time `recv`, which adds network delay): its top
  LEVELS levels on each side, best first, in YES terms (the page flips them to the player in focus). A message
  repeating an unchanged book carries the time of the book's last change, so one that arrived more than REPEAT_S
  after its time is dropped. The feed sends at most one message per market about every 100 ms, so changes inside
  100 ms arrive merged;
- every fill of the market from the fills table (data/derived/fills, the exchange's tape with the taker side:
  1 the taker bought YES, -1 bought NO, 0 unknown), which the websocket's trade stream only partly carries. The
  tape comes a day late, so after the newest business day the table holds, the websocket's trades stand in (about
  two thirds of the volume: no hidden fills there);
- the recorder's silences (recorder_gaps: down, or the laptop asleep), drawn as gaps;
- what the caller adds: the score lines, markers (the user's own fills), orders (one row per order of the user's,
  which the page alerts on when the playhead reaches it and takes a note on) and spans (stretches of the match the
  caller found: hidden until asked for, then shaded only up to the playhead, so watching stays blind to what follows).

An up/down market's case has no score: it carries `index` ([[t, price], ...], the price the market settles on, second by
second) and `target`, and the page shows that price against the target at the playhead. Its book, fills and silences come
from its own data folder (charts.pick.root).

The page (charts/replay_page.html, written beside the cases) opens at the moment (or a case's `open` time), replays
the book at any speed, and saves the user's notes in the browser as they type, with an export to CSV. With `lock`
(the default, for a blind read of a past entry) everything after the moment stays hidden until the notes are saved;
without it the whole match is open. The notes' fields are the batch's `form` (FORM in the page by default).

Numbers are packed as integers to keep a case's file small (a match is tens of thousands of messages): times in
ms from the case's t0, prices in tenths of a cent (YES price x 1000), sizes in hundredths of a contract.
"""
import glob
import json
import os
from datetime import datetime, timedelta, timezone
from collections.abc import Sequence
from typing import Any
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from charts.pick import DATA, root
from charts.sources import book_spans
from orderbook import tree
from orderbook.files import recorder_gaps as silences

LEVELS = 10          # book levels kept per side
REPEAT_S = 60.0      # a message arriving later than this after its time repeats an unchanged book
TEMPLATE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "replay_page.html")
NEW_YORK = ZoneInfo("America/New_York")     # a business day ends at 17:00 New York


def px(v: float) -> int:
    """A price to tenths of a cent (0.425 -> 425)."""
    return int(round(v * 1000))


def sz(v: float) -> int:
    """A size to hundredths of a contract."""
    return int(round(v * 100))


def book_messages(slug: str, t0: float, t1: float, data: str = DATA) -> list[list[Any]]:
    """Every book message of `slug` with its time in [t0, t1] (unix s): [time s, bid prices, bid sizes, ask prices,
    ask sizes], best first, packed."""
    data, tables = root(slug, data), []
    for path, _, _ in book_spans(data, t0, t1):
        t = pq.read_table(path, columns=["time", "recv", "bid_px", "bid_sz", "ask_px", "ask_sz"],
                          filters=[("slug", "==", slug)])
        if t.num_rows:
            tables.append(t)
    if not tables:
        return []
    t = pa.concat_tables(tables)
    secs = pc.cast(t["time"], pa.int64()).to_numpy() / 1e6
    recv = t["recv"].to_numpy()
    keep = (secs >= t0) & (secs <= t1) & (recv - secs <= REPEAT_S)
    order = np.argsort(secs, kind="stable")
    order = order[keep[order]]
    cols = {k: pc.list_slice(t[k], 0, LEVELS).to_pylist() for k in ("bid_px", "bid_sz", "ask_px", "ask_sz")}
    out = []
    for i in order:
        out.append([float(secs[i]),
                    [px(v) for v in cols["bid_px"][i] or []], [sz(v) for v in cols["bid_sz"][i] or []],
                    [px(v) for v in cols["ask_px"][i] or []], [sz(v) for v in cols["ask_sz"][i] or []]])
    return out


def recorder_gaps(t0: float, t1: float, slug: str = "", data: str = DATA) -> list[list[float]]:
    """The recorder's silences over [t0, t1] (unix s) as [from, to], cut to it: orderbook.files.recorder_gaps, no
    book message in any market for over its GAP_S, inside a file or between files. (Until 2026-12-18 the page drew
    only the stretches no file covered, which missed a laptop sleep inside one file's span: the 20:00 UTC file of
    2026-12-17 holds arrivals from 18:27 to 20:59 with none from 18:28 to 20:32.) With the slug of an up/down market:
    the silences of those markets' own recording."""
    if root(slug, data) != data:
        return [list(g) for g in tree.silences(os.path.join(root(slug, data), "derived", "ws", "book"), t0, t1)]
    days = pd.date_range(pd.Timestamp(t0, unit="s").normalize(), pd.Timestamp(t1, unit="s")).strftime("%Y-%m-%d")
    g = silences(list(days))
    return cut_gaps(list(zip(g.gap_start, g.gap_end)), t0, t1)


def cut_gaps(gaps: Sequence[Sequence[float]], t0: float, t1: float) -> list[list[float]]:
    """The gaps that overlap [t0, t1], cut to it, in time order."""
    return [[max(float(a), t0), min(float(b), t1)] for a, b in sorted(gaps) if b > t0 and a < t1]


def fills(slug: str, t0: float, t1: float, data: str = DATA) -> list[list[Any]]:
    """Every fill of `slug` with its time in [t0, t1]: [time s, YES price, qty, taker, on the websocket (bool), the
    taker's intent ("" when not on the websocket)], in the tape's order (fills of one sweep share a time), from the
    business-day files around the span (a business day runs from 17:00 New York the day before). The app's trade
    ticker shows only the websocket's fills (memory: 1 of 1 hidden fills checked showed no tick)."""
    data = root(slug, data)
    days = {datetime.fromtimestamp(x, timezone.utc).strftime("%Y-%m-%d") for x in np.arange(t0 - 86400, t1 + 2 * 86400, 86400)}
    out = []
    paths = sorted(glob.glob(os.path.join(data, "derived", "fills", "*.parquet")))
    for path in paths:
        if os.path.basename(path)[:10] not in days:
            continue
        t = pq.read_table(path, columns=["t", "price", "qty", "taker", "in_ws", "taker_intent"],
                          filters=[("slug", "==", slug)])
        for r in t.to_pylist():
            if t0 <= r["t"] <= t1:
                out.append([float(r["t"]), r["price"], r["qty"], int(r["taker"]), bool(r["in_ws"]),
                            r["taker_intent"] or ""])
    end = fills_end(paths)
    if t1 > end:
        out += ws_fills(slug, max(t0, end), t1, data)
    return sorted(out, key=lambda f: f[0])


def fills_end(paths: list[str]) -> float:
    """Where the fills table stops (unix s): 17:00 New York of the newest business day among these files (named
    <YYYY-MM-DD>.parquet); -inf when there are none."""
    if not paths:
        return float("-inf")
    day = datetime.strptime(os.path.basename(max(paths))[:10], "%Y-%m-%d")
    return (day.replace(tzinfo=NEW_YORK) + timedelta(hours=17)).timestamp()


def ws_fills(slug: str, t0: float, t1: float, data: str = DATA) -> list[list[Any]]:
    """The websocket's trades of `slug` with their exchange time in [t0, t1], as fills rows (all seen live): the
    taker bought YES when its side is BUY. They stand in for the tape where the fills table has not reached yet;
    the stream misses fills with no retail side (about a third of the volume). Files picked as the book's are (by
    the arrival times they hold), each book hour's trades twin."""
    out = []
    for path, _, _ in book_spans(data, t0 - 3600, t1 + 3600):
        tpath = path.replace(os.path.join("ws", "book"), os.path.join("ws", "trades"))
        if not os.path.exists(tpath):
            continue
        t = pq.read_table(tpath, columns=["time", "price", "qty", "taker_side", "taker_intent"],
                          filters=[("slug", "==", slug)])
        secs = pc.cast(t["time"], pa.int64()).to_numpy() / 1e6
        for s, r in zip(secs.tolist(), t.select(["price", "qty", "taker_side", "taker_intent"]).to_pylist()):
            if t0 <= s <= t1:
                side = 1 if r["taker_side"] == "BUY" else -1 if r["taker_side"] == "SELL" else 0
                out.append([s, r["price"], r["qty"], side, True, r["taker_intent"] or ""])
    return sorted(out, key=lambda f: f[0])


def pack(case: dict[str, Any]) -> dict[str, Any]:
    """Times to ms from t0 and numbers to integers. The case holds t0 and moment (unix s), and lists book
    ([t, bid px, bid sz, ask px, ask sz], prices already packed), fills ([t, price, qty, taker, on the websocket,
    taker intent]), score ([t, line, step, next server: 1 YES, 0 NO, None]), marks ([t, YES price, qty, kind, role,
    entry]) and gaps; optionally open (unix s: where the page opens, the moment by default) and orders ([t of the
    first fill, order id, kind, price of the side traded, qty, role, fills, description]) and spans ([from, to, level,
    text]: level 0 tiles the match and is shaded in turn, level 1 is a dashed line where it starts; the text shows
    under the mouse), and story ([from, to, headline, text]: a line per stretch, listed under the chart with a box for a note once
    the spans are on; story_title, its heading), and index with target (an up/down market's; prices in cents)."""
    t0 = case["t0"]

    def ms(x: float) -> int:
        return int(round((x - t0) * 1000))
    out = {k: v for k, v in case.items() if k not in ("book", "fills", "score", "marks", "gaps", "orders", "open", "spans",
                                                 "index", "story")}
    out["moment_ms"] = ms(case["moment"])
    out["open_ms"] = ms(case.get("open", case["moment"]))
    out["book"] = [[ms(m[0])] + m[1:] for m in case["book"]]
    out["fills"] = [[ms(f[0]), px(f[1]), sz(f[2]), f[3], int(f[4]), f[5]] for f in case["fills"]]
    out["score"] = [[ms(s[0])] + list(s[1:]) for s in case["score"]]
    out["marks"] = [[ms(m[0]), px(m[1]), sz(m[2])] + list(m[3:]) for m in case["marks"]]
    out["orders"] = [[ms(o[0]), o[1], o[2], px(o[3]), sz(o[4])] + list(o[5:]) for o in case.get("orders", [])]
    out["gaps"] = [[ms(a), ms(b)] for a, b in case["gaps"]]
    out["spans"] = [[ms(s[0]), ms(s[1])] + list(s[2:]) for s in case.get("spans", [])]
    if case.get("story"):
        out["story"] = [[ms(x[0]), ms(x[1])] + list(x[2:]) for x in case["story"]]
    if "index" in case:
        out["index"] = [[ms(t), int(round(p * 100))] for t, p in case["index"]]
    ends = [x[0] for k in ("book", "fills", "score") for x in out[k]] + [out["moment_ms"], out["open_ms"]]
    out["end_ms"] = max(ends)
    out["start_ms"] = min(ends)
    return out


def write(out_dir: str, batch: str, cases: list[dict[str, Any]], form: list[dict[str, Any]] | None = None,
          lock: bool = True, store: str | None = None) -> str:
    """Write each case to out_dir/cases/<id>.js and the page to out_dir/index.html; returns the page's path.
    Each case file sets window.CASEDATA[id], so the page loads one case at a time from file:// (a browser will
    not fetch a JSON file there). `form`: the notes' fields ({key, label, kind: text|checks|select, options, rows}),
    the page's FORM when None; `lock`: hide what follows the moment until the notes are saved; `store`: the name
    the notes are kept under in the browser (the batch by default; one name shared by several batches lets a case
    with the same id keep its notes across them)."""
    os.makedirs(os.path.join(out_dir, "cases"), exist_ok=True)
    listing = []
    for c in cases:
        p = pack(c)
        with open(os.path.join(out_dir, "cases", f"{p['id']}.js"), "w", encoding="utf-8") as f:
            f.write("window.CASEDATA=window.CASEDATA||{};window.CASEDATA[%s]=" % json.dumps(p["id"]))
            json.dump(p, f, separators=(",", ":"))
            f.write(";\n")
        item = {"id": p["id"], "label": p.get("label", p["id"])}
        if c.get("spans"):
            item["spans"] = True
        if c.get("story"):
            item["story"] = True
        if c.get("orders"):         # for the CSV export, which runs over every case without loading their files
            item["orders"] = [[o[1], datetime.fromtimestamp(o[0]).strftime("%Y-%m-%d %H:%M:%S"), o[7]]
                              for o in c["orders"]]
        listing.append(item)
    with open(TEMPLATE, encoding="utf-8") as f:
        page = f.read()
    page = (page.replace("/*CASES*/[]", json.dumps(listing)).replace("/*BATCH*/\"\"", json.dumps(batch))
            .replace("/*FORM*/null", json.dumps(form)).replace("/*LOCK*/true", json.dumps(lock))
            .replace("/*STORE*/null", json.dumps(store)))
    path = os.path.join(out_dir, "index.html")
    with open(path, "w", encoding="utf-8") as f:
        f.write(page)
    return path
