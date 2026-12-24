"""The tables of the Bitcoin up/down markets (polymarket/updown.py), in data/updown/derived/:

    python -m derive.updown                 # what is missing or older than its raw file
    python -m derive.updown --fills-only    # only the fills

  windows.parquet            one row per settled window: slug, asset, horizon, start and end (UTC seconds), target (the
                             price to beat), final (the price at the end), result_yes (1 Up, 0 Down: Up when final >=
                             target, in every window with both prices), status, fee_coefficient (the lowest volume
                             tier's, as shown on the day it was read; what is charged: derive/fees.py, sport "crypto")
  prices/<asset>/<UTC day>.parquet   the index second by second: t (the second's start, UTC), open, high, low, close
  fills/<business day>.parquet       every fill on the exchange's tape, with the columns of derive/fills.py
  ws/{book,trades}/<UTC day>/<hour>.parquet    the recorded books and trades (recorder/ws_to_parquet.py)

The target is the index's price of the second before the start (prices row t = start - 1), the final price that of the
second before the end (t = end - 1): equal to the cent in every window since 2026-11-09 (checked 2026-12-24).
Windows that never existed: before each kind's first (15m and 1h 2026-09-23, 1d 2026-10-04, 5m 2026-10-22 16:30 UTC) and
in some hours the exchange was closed (06:00 to 08:00 New York on five Thursdays, one hour on 11-13 and 11-24). 92 have a
result without both prices, which the exchange left empty.

Windows and prices come from fetch/fetch_updown.py. The result is the market's own (its settled outcome prices), not the
daily market report's: the report of a 1d window's last day still shows a mark, not the settlement, and derive/results.py
therefore takes these markets from here.

Fills: the tape has every fill since the markets began (2026-09-23). The taker side and the routes need the websocket's
record, so they are unknown ("" and 0) before it began on 2026-12-24, and in its gaps. The labelling is derive/fills.py's,
run on a few windows at a time: a day is over 3 million fills, about ten times the matches', and one join over all of
them would take gigabytes. A business day is built once the recorded books reach past its end, or at once when it ended
before the recording began.
"""
import argparse
import glob
import gzip
import json
import os
import time
from collections.abc import Iterator
from multiprocessing import Pool
from typing import Any

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from derive import data, write_parquet
from derive.fills import WS_COLS, fills_table, label, read_books, read_tape, span, tape_files
from orderbook import tree
from orderbook.files import uptime
from polymarket import updown
from polymarket.isotime import iso_time

RAW = data("updown", "raw")
OUT = data("updown", "derived")
WINDOWS = os.path.join(OUT, "windows.parquet")
PRICES = os.path.join(OUT, "prices")
FILLS = os.path.join(OUT, "fills")
WS = os.path.join(OUT, "ws")
SINCE = "20260923"           # the first business day of the tape with these markets
CHUNK = 400_000              # fills labelled at once
WORKERS = 3                  # the default pool size
WINDOW_COLS = ["slug", "asset", "horizon", "start", "end", "target", "final", "result_yes", "status", "fee_coefficient"]


def log(msg: str) -> None:
    print(f"[{time.strftime('%H:%M:%S')}] {msg}", flush=True)


# ---------------------------------------------------------------- windows

def window_row(m: dict[str, Any]) -> list[Any] | None:
    """The table's row of one market as the API returns it, None for another kind of market."""
    w = updown.parse(m["slug"])
    if w is None:
        return None
    terms = m.get("assetPriceTerms") or {}

    def usd(key: str) -> float:
        return float((terms.get(key) or {}).get("value") or "nan")

    status = (m.get("status") or "").replace("MARKET_STATUS_", "")
    prices = json.loads(m.get("outcomePrices") or "[]")
    result = float(prices[0]) if status == "RESOLVED" and prices else np.nan
    return [w.slug, w.asset, w.horizon, w.start, w.end, usd("priceToBeat"), usd("settlementPrice"), result, status,
            float(m.get("feeCoefficient") or "nan")]


def saved_markets() -> Iterator[dict[str, Any]]:
    for path in sorted(glob.glob(os.path.join(RAW, "markets", "*.jsonl.gz"))):
        with gzip.open(path, "rt", encoding="utf-8") as f:
            try:
                for line in f:
                    yield json.loads(line)
            except (EOFError, ValueError):          # a file still being written ends mid-member
                continue


def build_windows() -> pd.DataFrame:
    """Each window from its latest save, and the checks: the terms' span is the slug's, and the result follows from the
    two prices."""
    latest: dict[str, tuple[float, list[Any]]] = {}
    odd = 0
    for d in saved_markets():
        r = window_row(d["market"])
        if r is None:
            continue
        terms = d["market"].get("assetPriceTerms") or {}
        if terms.get("windowStart") and abs(iso_time(terms["windowStart"]) - r[3]) + abs(iso_time(terms["windowEnd"]) - r[4]) > 1:
            odd += 1
        if r[0] not in latest or d["recv"] >= latest[r[0]][0]:
            latest[r[0]] = (d["recv"], r)
    t = pd.DataFrame([r for _, r in latest.values()], columns=WINDOW_COLS).sort_values(["start", "end"], ignore_index=True)
    os.makedirs(OUT, exist_ok=True)
    write_parquet(t, WINDOWS)
    k = t.dropna(subset=["target", "final", "result_yes"])
    off = k[(k.final >= k.target) != (k.result_yes == 1)]
    log(f"windows: {len(t):,} ({t.horizon.value_counts().to_dict()}), {t.result_yes.mean():.1%} Up; "
        f"{len(t) - len(k)} without both prices or a result; {len(off)} whose result does not follow from its prices"
        f"{' ' + str(off.slug.tolist()[:3]) if len(off) else ''}; {odd} whose span differs from the slug's")
    return t


# ---------------------------------------------------------------- the index

def price_table(answers: list[dict[str, Any]]) -> pd.DataFrame:
    """A day's answers -> one row per second. A second the exchange has no price for is left out."""
    rows = [(c["timestamp"], c["open"], c["high"], c["low"], c["close"])
            for a in answers for s in a.get("series") or [] for c in s["candles"] if int(c.get("tickCount") or 0) > 0]
    t = pd.DataFrame(rows, columns=["t", "open", "high", "low", "close"]).drop_duplicates("t").sort_values("t")
    return t.astype({"t": "int64", "open": float, "high": float, "low": float, "close": float}).reset_index(drop=True)


def build_prices() -> int:
    n = 0
    for asset in updown.ASSETS:
        os.makedirs(os.path.join(PRICES, asset), exist_ok=True)
        for path in sorted(glob.glob(os.path.join(RAW, "prices", asset, "*.jsonl.gz"))):
            out = os.path.join(PRICES, asset, os.path.basename(path).replace(".jsonl.gz", ".parquet"))
            if os.path.exists(out) and os.path.getmtime(out) >= os.path.getmtime(path):
                continue
            with gzip.open(path, "rt", encoding="utf-8") as f:
                t = price_table([json.loads(line) for line in f])
            write_parquet(t, out)
            n += 1
            if len(t) < 86400:
                log(f"{asset} index {os.path.basename(out)[:10]}: {86400 - len(t):,} seconds without a price")
    log(f"index: {n} days built")
    return n


# ---------------------------------------------------------------- fills

def fills_file(day: str) -> str:
    return os.path.join(FILLS, f"{day[:4]}-{day[4:6]}-{day[6:]}.parquet")


def read_ws(files: list[str], lo: float, hi: float) -> pd.DataFrame:
    """The websocket's fills with an exchange time in [lo, hi), from the trades files beside these book files."""
    parts = []
    for path in files:
        twin = path.replace(os.path.join(WS, "book"), os.path.join(WS, "trades"))
        if not os.path.exists(twin):
            continue
        t = pq.read_table(twin, columns=WS_COLS)
        us = pc.cast(pc.cast(t["time"], pa.timestamp("us")), pa.int64())
        t = t.set_column(t.schema.get_field_index("time"), "us", us)
        t = t.filter(pc.and_(pc.greater_equal(t["us"], int(lo * 1e6)), pc.less(t["us"], int(hi * 1e6))))
        if t.num_rows:
            parts.append(t.to_pandas())
    if not parts:
        return pd.DataFrame(columns=["us", *WS_COLS[1:]])
    return pd.concat(parts, ignore_index=True)


def chunks(counts: "pd.Series[int]", size: int = CHUNK) -> list[list[str]]:
    """The slugs (counts: fills per slug, by slug) in runs of about `size` fills."""
    out: list[list[str]] = [[]]
    n = 0
    for slug, k in counts.items():
        if n and n + k > size:
            out.append([])
            n = 0
        out[-1].append(str(slug))
        n += k
    return out


def build_day(job: tuple[str, str]) -> dict[str, Any]:
    day, tape_path = job
    t0 = time.time()
    lo, hi = span(day)
    tape = read_tape(tape_path, {w.slug for w in updown.between(lo, hi)})
    folder = os.path.join(WS, "book")
    files = [p for p, _, _ in tree.spans(folder, lo - 3600, hi + 3600)]
    ws = read_ws(files, lo, hi)
    gaps = np.array(tree.silences(folder, lo - 3600, hi), float).reshape(-1, 2)
    G = uptime(gaps[:, 0], gaps[:, 1])
    tables, seen = [], []
    for slugs in chunks(tape.groupby("slug").size()):
        out, checks = label(tape[tape.slug.isin(slugs)], ws[ws.slug.isin(slugs)], read_books(files, slugs) if files else {}, G)
        tables.append(fills_table(out.sort_values(["slug", "t"], kind="stable")))
        seen.append({k: checks[k] for k in ("fills", "markets", "ws_fills", "ws_matched")}
                    | {"taker_known": int((out.taker != 0).sum()), "route_known": int((out.taker_route != "").sum())})
    os.makedirs(FILLS, exist_ok=True)
    tmp = fills_file(day) + ".tmp"
    pq.write_table(pa.concat_tables(tables).unify_dictionaries(), tmp, compression="zstd")
    os.replace(tmp, fills_file(day))
    total = {k: sum(c[k] for c in seen) for k in seen[0]}
    n = max(total["fills"], 1)
    return {"day": day, **total, "taker_known": total["taker_known"] / n, "route_known": total["route_known"] / n,
            "seconds": round(time.time() - t0, 1)}


def recorded() -> tuple[float, float]:
    """The first and last arrival in the recorded books; (inf, -inf) before there are any."""
    files = sorted(glob.glob(os.path.join(WS, "book", "*", "*.parquet")))
    ends = [tree.spans(os.path.join(WS, "book"), t, t + 86400) for t in
            (pd.Timestamp(os.path.basename(os.path.dirname(f)), tz="UTC").timestamp() for f in files[:1] + files[-1:])]
    flat = [s for e in ends for s in e]
    return (min(s[1] for s in flat), max(s[2] for s in flat)) if flat else (np.inf, -np.inf)


def todo() -> list[tuple[str, str]]:
    """(business day, tape file) of the days to build."""
    first, last = recorded()
    out = []
    for d, path in sorted(tape_files().items()):
        if d < SINCE or first < span(d)[1] and last < span(d)[1]:
            continue
        o = fills_file(d)
        if not os.path.exists(o) or os.path.getmtime(o) < os.path.getmtime(path):
            out.append((d, path))
    return out


def build_fills(workers: int = WORKERS) -> pd.DataFrame:
    days = todo()
    if not days:
        log("fills: nothing to build")
        return pd.DataFrame()
    log(f"fills: {len(days)} business days ({days[0][0]}..{days[-1][0]}) on {workers} workers")
    rows = []
    with Pool(min(workers, len(days))) as pool:
        for r in pool.imap(build_day, days):
            rows.append(r)
            log(f"{r['day']}: {r['fills']:,} fills in {r['markets']} markets; ws fills matched {r['ws_matched']:,} of "
                f"{r['ws_fills']:,}; taker known {r['taker_known']:.1%}, route known {r['route_known']:.1%}; {r['seconds']} s")
    new = pd.DataFrame(rows)
    path = os.path.join(FILLS, "summary.csv")
    if os.path.exists(path):
        old = pd.read_csv(path, dtype={"day": str})
        new = pd.concat([old[~old.day.isin(new.day)], new], ignore_index=True)
    new.sort_values("day").to_csv(path, index=False)
    return new


def build(workers: int = WORKERS) -> None:
    build_windows()
    build_prices()
    build_fills(workers)


def main() -> None:
    ap = argparse.ArgumentParser(description=(__doc__ or "").split("\n")[0])
    ap.add_argument("--fills-only", action="store_true")
    ap.add_argument("--workers", type=int, default=WORKERS)
    a = ap.parse_args()
    if a.fills_only:
        build_fills(a.workers)
    else:
        build(a.workers)


if __name__ == "__main__":
    main()
