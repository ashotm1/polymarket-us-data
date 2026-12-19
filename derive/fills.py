"""Every fill on the exchange in the markets the websocket recorder had, one Parquet file per business day,
with what the tape alone lacks: each fill's taker side and each side's route.

    python -m derive.fills                  # build the business days not built yet (or whose tape file changed)
    python -m derive.fills --all            # rebuild every day
    python -m derive.fills --day 20261120   # one day

Inputs: data/raw/time_and_sales (the exchange's Time & Sales tape: every fill, no side), data/derived/ws/trades
(the fills the websocket sent, with both sides' intents) and data/derived/ws/book (the best prices, for the side
of fills the websocket did not send). Output: data/derived/fills/<business day YYYY-MM-DD>.parquet, sorted by
slug then time (tape order within a time), and summary.csv (one row per day, the checks below).

Days. A business day D runs from 17:00 New York time on D-1 to 17:00 on D, as the tape's files do. A day is
built once the ws book has been built past its end. Markets: those with at least one book message in the
files spanning the day before through the day after (the recorder's scope: tennis, table tennis, esports,
efootball, every bet type). The neighbouring days count because a market can trade before the recorder has
it: an ITF doubles match traded from 2026-10-21 15:27 UTC while the recorder held no book for it until the next
business day (the first build took only the day's own files and left those fills out). Such fills have no
side or route, but they are in the table, so volume stays the exchange's full record.

The join. The websocket trade stream sends a fill only when at least one side carries an order intent
(memory: exchange-trade-tape), and a fill it sends is in the tape at the same microsecond, price and quantity
(on 2026-11-20 all 166,113 ws fills matched exactly). So the join is exact: (slug, microsecond, price,
quantity, and the fill's occurrence among equal keys, since one taker order can print equal fills at one
time). A tape fill with a twin has `in_ws` true.

Columns:
  slug, t                  market; exchange time, UTC seconds (microsecond precision)
  price, qty               YES price; contracts
  in_ws                    the websocket sent this fill
  taker                    1 the taker bought YES, -1 bought NO, 0 unknown
  taker_from               "ws" (the websocket's taker side), "book", or "" when unknown. From the book: a fill
                           at the YES ask of the last book message strictly before it bought YES, at the bid
                           bought NO; inside the spread, with no message before it,
                           or after a recorder gap since that message, unknown. Known for 99.7-99.8% of the
                           fills the websocket sent or the book was recorded for (11-20..11-24); the day's
                           unknowns are fills while the book was not recorded: on 2026-11-24 11% of fills, 91% of
                           them before the recorder's first book message for the market (pre-match trading), the
                           rest in markets with no recorded book that day; on 11-20 (recorder down) 40%
  maker_intent, taker_intent  the websocket's intent per side (BUY_LONG, SELL_LONG, BUY_SHORT, SELL_SHORT, or
                           UNDEFINED); "" for fills the websocket did not send
  maker_route, taker_route "retail" for an order with an intent (the retail API, the app), "inst" for one without
                           (the partner gRPC or FIX route: FCMs and institutions, not only market makers), ""
                           unknown. A fill the websocket did not send gets "inst" on both sides when the book was
                           being recorded at that moment (a book message before it, no recorder gap since), since
                           only fills between two orders without intent are left out of the stream; otherwise "".
                           Except in a silent market (below), where such fills get "".

Silent markets: 50 or more fills while the book was recorded and none in_ws that day. A trade subscription
lost while the book's stayed up looks like this: on 2026-11-14 22:00-23:20 UTC six Setka markets had 100-270
fills each and thousands of book messages but no ws fill, while the other Setka markets' fills came through
the stream as usual. Their tape-only fills would read as institutional, so their route is left unknown. A
market really traded only between institutional orders loses its labels the same way (unknown, not wrong).
A subscription lost for part of a market's life is not caught.

Checks (summary.csv, and logged per day): the share of fills in_ws (every ws fill found its tape twin on every
day of the first build); for in_ws fills where the book rule also gives a side, the share where it agrees
with the websocket (agree: 99.8-99.96% per day); the shares with a known side and route (low on days with
recorder downtime: 21% on 2026-10-28, nothing on 10-29); and the count of silent markets.
"""
import argparse
import glob
import os
import time
from multiprocessing import Pool

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from derive import data
from orderbook.files import book_files, book_index, recorder_gaps, uptime

TAPE_DIR = data("raw", "time_and_sales")
FILLS = data("derived", "fills")
OUT = FILLS
WS_TRADES = data("derived", "ws", "trades")
SINCE = "20261017"          # the first day of the ws recordings
WORKERS = 3                 # the default pool size
EPS = 1e-6


def tape_files():
    """{business day YYYYMMDD: path of its newest saved version}."""
    idx = pd.read_csv(os.path.join(TAPE_DIR, "index.csv"), dtype={"day": str})
    idx = idx.sort_values("last_modified").groupby("day").tail(1)
    return {d: os.path.join(TAPE_DIR, f) for d, f in zip(idx.day, idx.file)}


def fills_file(day):
    """The fills table's file of a business day YYYYMMDD."""
    return os.path.join(FILLS, f"{day[:4]}-{day[4:6]}-{day[6:]}.parquet")
SILENT_MIN = 50             # fills a market needs to count as silent
INTENTS = {"BUY_LONG", "SELL_LONG", "BUY_SHORT", "SELL_SHORT"}
WS_COLS = ["time", "slug", "price", "qty", "maker_intent", "taker_intent", "taker_side"]
OUT_COLS = ["slug", "t", "price", "qty", "in_ws", "taker", "taker_from", "maker_intent", "taker_intent",
            "maker_route", "taker_route"]


def log(msg):
    print(f"[{time.strftime('%H:%M:%S')}] {msg}", flush=True)


def span(day: str) -> tuple[float, float]:
    """A business day YYYYMMDD -> (start, end) in UTC seconds: 17:00 New York on the day before to 17:00. Both
    ends are local 17:00, so a day across a clock change lasts 23 or 25 hours (the first build took 24 hours
    back from the end, which on 2026-11-01 left out the first hour's ws fills)."""
    d = pd.Timestamp(f"{day[:4]}-{day[4:6]}-{day[6:]}")
    end = pd.Timestamp(f"{d:%Y-%m-%d} 17:00", tz="America/New_York")
    start = pd.Timestamp(f"{d - pd.Timedelta(days=1):%Y-%m-%d} 17:00", tz="America/New_York")
    return start.timestamp(), end.timestamp()


def out_file(day: str) -> str:
    return fills_file(day)


# ---------------------------------------------------------------- labelling (pure, tested)

def join_keys(slug, us, price, qty) -> pd.DataFrame:
    """Exact join keys: price to 1/10,000, quantity to 1/1,000,000, and the occurrence among equal keys."""
    k = pd.DataFrame({"slug": np.asarray(slug, dtype=object), "us": np.asarray(us, np.int64),
                      "px": np.rint(np.asarray(price, float) * 1e4).astype(np.int64),
                      "q": np.rint(np.asarray(qty, float) * 1e6).astype(np.int64)})
    k["occ"] = k.groupby(["slug", "us", "px", "q"], sort=False).cumcount()
    return k


def route(intent: np.ndarray) -> np.ndarray:
    return np.where(np.isin(intent, list(INTENTS)), "retail", np.where(intent == "UNDEFINED", "inst", ""))


def book_side(books: dict, slugs: np.ndarray, t: np.ndarray, price: np.ndarray, G) -> tuple[np.ndarray, np.ndarray]:
    """Per fill: the taker side from the last book message strictly before it (1, -1, 0), and whether the book
    was being recorded then (a message before it and no recorder gap since)."""
    side = np.zeros(len(t), np.int8)
    covered = np.zeros(len(t), bool)
    for s, idx in pd.Series(np.arange(len(t))).groupby(slugs, sort=False).indices.items():
        b = books.get(s)
        if b is None:
            continue
        tb, bid, ask = b
        ft, fp = t[idx], price[idx]
        j = np.searchsorted(tb, ft, side="left") - 1
        jj = np.maximum(j, 0)
        ok = (j >= 0) & ((ft - tb[jj]) - (G(ft) - G(tb[jj])) <= 1.0)
        v = np.zeros(len(idx), np.int8)
        v[ok & (fp >= ask[jj] - EPS)] = 1
        v[ok & (fp <= bid[jj] + EPS)] = -1
        side[idx], covered[idx] = v, ok
    return side, covered


def label(tape: pd.DataFrame, ws: pd.DataFrame, books: dict, G) -> tuple[pd.DataFrame, dict]:
    """tape: slug, us, price, qty (tape order). ws: the same plus maker_intent, taker_intent, taker_side.
    books: {slug: (times, best bid, best ask)}, times sorted. G: recorder uptime (orderbook.files.uptime).
    Returns the labelled fills (OUT_COLS, tape order) and the day's checks."""
    kt = join_keys(tape.slug, tape.us, tape.price, tape.qty)
    kw = join_keys(ws.slug, ws.us, ws.price, ws.qty)
    for c in ("maker_intent", "taker_intent", "taker_side"):
        kw[c] = ws[c].fillna("").astype(str).to_numpy()
    m = kt.merge(kw, on=["slug", "us", "px", "q", "occ"], how="left", indicator=True)   # keeps tape order
    in_ws = (m.pop("_merge") == "both").to_numpy()
    n_ws_matched = int(in_ws.sum())

    slugs = kt.slug.to_numpy()
    t = kt.us.to_numpy() / 1e6
    price = np.asarray(tape.price, float)
    bside, covered = book_side(books, slugs, t, price, G)
    wside = np.select([m.taker_side.to_numpy() == "BUY", m.taker_side.to_numpy() == "SELL"], [1, -1], 0)
    taker = np.where(in_ws, wside, bside).astype(np.int8)
    taker_from = np.where(in_ws & (wside != 0), "ws", np.where(~in_ws & (bside != 0), "book", ""))

    per = pd.DataFrame({"slug": slugs, "in_ws": in_ws, "covered": covered}).groupby("slug", sort=False).agg(
        n=("in_ws", "size"), ws=("in_ws", "sum"), rec=("covered", "sum"))
    silent = per.index[(per.n >= SILENT_MIN) & (per.rec >= SILENT_MIN) & (per.ws == 0)]
    mi = np.where(in_ws, m.maker_intent.fillna("").to_numpy(), "")
    ti = np.where(in_ws, m.taker_intent.fillna("").to_numpy(), "")
    tape_only = np.where(~in_ws & covered & ~np.isin(slugs, silent), "inst", "")
    out = pd.DataFrame({"slug": slugs, "t": t, "price": price, "qty": np.asarray(tape.qty, float), "in_ws": in_ws,
                        "taker": taker, "taker_from": taker_from, "maker_intent": mi, "taker_intent": ti,
                        "maker_route": np.where(in_ws, route(mi), tape_only),
                        "taker_route": np.where(in_ws, route(ti), tape_only)})

    both = in_ws & (bside != 0) & (wside != 0)
    checks = {"fills": len(out), "markets": int(per.shape[0]), "ws_fills": len(ws), "ws_matched": n_ws_matched,
              "in_ws": float(in_ws.mean()) if len(out) else np.nan,
              "taker_known": float((taker != 0).mean()) if len(out) else np.nan,
              "route_known": float((out.taker_route != "").mean()) if len(out) else np.nan,
              "agree": float((bside[both] == wside[both]).mean()) if both.any() else np.nan,
              "silent": len(silent)}
    return out, checks


# ---------------------------------------------------------------- reading one day

def read_tape(path: str, slugs: set) -> pd.DataFrame:
    parts = []
    for ch in pd.read_csv(path, header=0, names=["ts", "slug", "price", "qty"], chunksize=500_000,
                          dtype={"ts": str, "slug": str, "price": float, "qty": float}):
        ch = ch[ch.slug.isin(slugs)]
        if len(ch):
            parts.append(ch)
    if not parts:
        return pd.DataFrame({"slug": [], "us": np.zeros(0, np.int64), "price": [], "qty": []})
    d = pd.concat(parts, ignore_index=True)
    d["us"] = pd.to_datetime(d.pop("ts"), utc=True, format="ISO8601").astype("datetime64[us, UTC]").astype("int64")
    return d[["slug", "us", "price", "qty"]]


def read_ws(lo: float, hi: float) -> pd.DataFrame:
    """ws fills with exchange time in [lo, hi). Hour files go by write time (a stalled flush puts hours into a
    later file), so the files of the day before through the day after are read and filtered by time."""
    days = pd.date_range(pd.Timestamp(lo, unit="s").floor("D") - pd.Timedelta(days=1),
                         pd.Timestamp(hi, unit="s").floor("D") + pd.Timedelta(days=1)).strftime("%Y-%m-%d")
    files = [f for d in days for f in sorted(glob.glob(os.path.join(WS_TRADES, d, "*.parquet")))]
    parts = [pq.read_table(f, columns=WS_COLS).to_pandas() for f in files]
    parts = [p for p in parts if len(p)]
    if not parts:
        return pd.DataFrame(columns=["slug", "us", "price", "qty", "maker_intent", "taker_intent", "taker_side"])
    w = pd.concat(parts, ignore_index=True)
    w["us"] = w.pop("time").astype("datetime64[us]").astype("int64")
    w = w[(w.us >= lo * 1e6) & (w.us < hi * 1e6)]
    return w.reset_index(drop=True)


def read_books(paths, slugs) -> dict:
    """{slug: (times, best bid, best ask)} from OPEN book messages of these markets, sorted by time."""
    parts = []
    for p in paths:
        t = pq.read_table(p, columns=["time", "slug", "best_bid", "best_ask"],
                          filters=[("slug", "in", slugs), ("state", "==", "OPEN")])
        if not t.num_rows:
            continue
        tm = t.column("time").combine_chunks()
        unit = {"s": 1, "ms": 1e3, "us": 1e6, "ns": 1e9}[tm.type.unit]
        parts.append(pd.DataFrame({"slug": t.column("slug").to_numpy(),
                                   "t": tm.cast(pa.int64()).to_numpy() / unit,
                                   "bid": np.asarray(t.column("best_bid").to_numpy(), float),
                                   "ask": np.asarray(t.column("best_ask").to_numpy(), float)}))
    if not parts:
        return {}
    b = pd.concat(parts, ignore_index=True).sort_values(["slug", "t"], kind="stable")
    return {s: (g.t.to_numpy(), g.bid.to_numpy().round(4), g.ask.to_numpy().round(4))
            for s, g in b.groupby("slug", sort=False)}


def book_slugs(paths) -> set:
    s: set = set()
    for p in paths:
        s |= set(pq.read_table(p, columns=["slug"]).column(0).unique().to_pylist())
    return s


SCHEMA = pa.schema([("slug", pa.string()), ("t", pa.float64()), ("price", pa.float64()), ("qty", pa.float64()),
                    ("in_ws", pa.bool_()), ("taker", pa.int8())] +
                   [(c, pa.string()) for c in OUT_COLS[6:]])


def fills_table(out: pd.DataFrame) -> pa.Table:
    """The day's rows as written: a fixed schema, so a day with no fills (the recorder down all day) still has
    typed columns, and slug dictionary-encoded."""
    tbl = pa.Table.from_pandas(out[OUT_COLS], schema=SCHEMA, preserve_index=False)
    return tbl.set_column(0, "slug", tbl.column("slug").dictionary_encode())


def build_day(job) -> dict:
    day, tape_path, paths, scope_paths, gs, ge = job
    t0 = time.time()
    lo, hi = span(day)
    G = uptime(gs, ge)
    tape = read_tape(tape_path, book_slugs(scope_paths))
    ws = read_ws(lo, hi)
    ws = ws[ws.slug.isin(set(tape.slug))] if len(tape) else ws.iloc[:0]
    books = read_books(paths, sorted(set(tape.slug))) if len(tape) else {}
    out, checks = label(tape, ws, books, G)
    out = out.sort_values(["slug", "t"], kind="stable").reset_index(drop=True)
    tbl = fills_table(out)
    os.makedirs(OUT, exist_ok=True)
    tmp = out_file(day) + ".tmp"
    pq.write_table(tbl, tmp, compression="zstd")
    os.replace(tmp, out_file(day))
    return {"day": day, **checks, "seconds": round(time.time() - t0, 1)}


# ---------------------------------------------------------------- build

def todo(rebuild=False, only=None) -> list:
    """Business days to build: on the tape, from SINCE, ending before the newest built ws book message, and
    not built yet or older than their tape file (unless rebuild)."""
    tape = tape_files()
    index = book_index()
    ws_end = float(index.hi.max()) if len(index) else 0.0
    days = []
    for d, p in sorted(tape.items()):
        if d < SINCE or (only and d not in only) or span(d)[1] > ws_end:
            continue
        o = out_file(d)
        if rebuild or only or not os.path.exists(o) or os.path.getmtime(o) < os.path.getmtime(p):
            days.append(d)
    return days


def build(rebuild=False, only=None, workers=WORKERS) -> pd.DataFrame:
    days = todo(rebuild, only)
    if not days:
        log("fills: nothing to build")
        return pd.DataFrame()
    log(f"fills: {len(days)} business days ({days[0]}..{days[-1]}) on {workers} workers")
    tape = tape_files()
    index = book_index()
    utc_days = sorted({pd.Timestamp(x, unit="s").strftime("%Y-%m-%d") for d in days for x in span(d)})
    gaps = recorder_gaps(utc_days)
    gs, ge = gaps.gap_start.to_numpy(float), gaps.gap_end.to_numpy(float)
    jobs = []
    for d in days:
        lo, hi = span(d)
        jobs.append((d, tape[d], book_files(index, lo, hi).path.tolist(),
                     book_files(index, lo - 86400, hi + 86400).path.tolist(), gs, ge))
    rows = []
    with Pool(workers) as pool:
        for r in pool.imap(build_day, jobs):
            rows.append(r)
            log(f"{r['day']}: {r['fills']:,} fills in {r['markets']:,} markets; in_ws {r['in_ws']:.1%} "
                f"(ws fills matched {r['ws_matched']:,} of {r['ws_fills']:,}); taker known {r['taker_known']:.1%}, "
                f"route known {r['route_known']:.1%}; book agrees with ws {r['agree']:.2%}; "
                f"silent markets {r['silent']}; {r['seconds']} s")
    new = pd.DataFrame(rows)
    path = os.path.join(OUT, "summary.csv")
    if os.path.exists(path):
        old = pd.read_csv(path, dtype={"day": str})
        new = pd.concat([old[~old.day.isin(new.day)], new], ignore_index=True)
    new.sort_values("day").to_csv(path, index=False)
    return new


def main():
    ap = argparse.ArgumentParser(description=(__doc__ or "").split("\n")[0])
    ap.add_argument("--all", action="store_true", help="rebuild every day")
    ap.add_argument("--day", action="append", help="build this business day (YYYYMMDD); repeatable")
    ap.add_argument("--workers", type=int, default=WORKERS)
    a = ap.parse_args()
    build(rebuild=a.all, only=set(a.day) if a.day else None, workers=a.workers)


if __name__ == "__main__":
    main()
