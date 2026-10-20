#!/usr/bin/env python3
"""Turn recorded websocket hours into Parquet tables for analysis.

    .venv/Scripts/python.exe -m recorder.ws_to_parquet            all finished hours not yet built
    .venv/Scripts/python.exe -m recorder.ws_to_parquet --rebuild  rebuild everything

The recorder (ws.py) keeps the server's messages untouched in
data/raw/ws/; that stays the original. This builds two tables per UTC hour in
data/derived/ws/ (gitignored there, rebuildable in minutes):

  trades/<date>/<hour>.parquet   one row per fill
  book/<date>/<hour>.parquet     one row per book update, full depth as lists

Parquet stores each column separately and typed, so "every Zverev trade
price" reads one column of one market instead of decompressing and parsing
every JSON line; it is also smaller, because the JSON repeats field names,
"currency":"USD" and the slug in every message.

Times: `recv` is the laptop's arrival clock, which ran ~1-1.7 s ahead of the
server on 2026-10-17; `time` is the server's own timestamp (transactTime for
books, tradeTime for trades), in UTC microseconds. Use `time` for analysis.

Prices are YES (player A / first-listed) prices, as in the stream. Side and
intent lose their enum prefixes (ORDER_SIDE_BUY -> BUY). Hours still being
written (the current UTC hour) are skipped.

Reads both raw layouts: data/raw/ws/<channel>/<date>/<hour>.jsonl.gz and the
first day's mixed data/raw/ws/<date>/<hour>.jsonl.gz.
"""
import argparse
import glob
import json
import os
import re
import time
import zlib
from datetime import datetime, timezone
from multiprocessing import Pool

import pyarrow as pa
import pyarrow.parquet as pq

from polymarket.isotime import iso_micros
from runtime import ROOT

RAW = os.path.join(ROOT, "data", "raw", "ws")
OUT = os.path.join(ROOT, "data", "derived", "ws")
BATCH = 10_000      # rows per write; full-depth lists make rows heavy, and RAM is tight
WORKERS = 4         # each holds one batch; 8 would crowd the laptop's ~2.4 GB free

# UTC microseconds, untagged: tagged times need the tzdata package on Windows to read, and
# Python datetimes cannot hold nanoseconds; sub-microsecond order is not meaningful here anyway
TS = pa.timestamp("us")
F = pa.float64()
TRADES = pa.schema([
    ("recv", F), ("time", TS), ("slug", pa.string()), ("price", F), ("qty", F), ("id", pa.string()),
    ("state", pa.string()),
    ("maker_side", pa.string()), ("maker_intent", pa.string()),
    ("taker_side", pa.string()), ("taker_intent", pa.string()),
])
BOOK = pa.schema([
    ("recv", F), ("time", TS), ("slug", pa.string()), ("state", pa.string()),
    ("best_bid", F), ("best_ask", F), ("bid_qty", F), ("ask_qty", F),
    ("bid_px", pa.list_(F)), ("bid_sz", pa.list_(F)), ("ask_px", pa.list_(F)), ("ask_sz", pa.list_(F)),
    ("last_trade_px", F), ("last_trade_qty", F), ("shares_traded", F), ("notional_traded", F),
    ("open_interest", F), ("current_px", F),
])


def px(d):
    v = (d or {}).get("value") if isinstance(d, dict) else d
    return float(v) if v not in (None, "") else None


def short(enum):
    return re.sub(r"^(ORDER_SIDE_|ORDER_INTENT_)", "", enum or "") or None


def trade_row(recv, t):
    m, k = t.get("maker") or {}, t.get("taker") or {}
    return {"recv": recv, "time": iso_micros(t.get("tradeTime")), "slug": t.get("marketSlug"),
            "price": px(t.get("price")), "qty": px(t.get("quantity")), "id": t.get("id"),
            "state": (t.get("state") or "").replace("TRADE_STATE_", "") or None,
            "maker_side": short(m.get("side")), "maker_intent": short(m.get("intent")),
            "taker_side": short(k.get("side")), "taker_intent": short(k.get("intent"))}


def book_row(recv, d):
    bids, asks, s = d.get("bids") or [], d.get("offers") or [], d.get("stats") or {}
    return {"recv": recv, "time": iso_micros(d.get("transactTime")), "slug": d.get("marketSlug"),
            "state": (d.get("state") or "").replace("MARKET_STATE_", "") or None,
            "best_bid": px(bids[0]["px"]) if bids else None, "best_ask": px(asks[0]["px"]) if asks else None,
            "bid_qty": px(bids[0]["qty"]) if bids else None, "ask_qty": px(asks[0]["qty"]) if asks else None,
            "bid_px": [px(b["px"]) for b in bids], "bid_sz": [px(b["qty"]) for b in bids],
            "ask_px": [px(a["px"]) for a in asks], "ask_sz": [px(a["qty"]) for a in asks],
            "last_trade_px": px(s.get("lastTradePx")), "last_trade_qty": px(s.get("lastTradeQty")),
            "shares_traded": px(s.get("sharesTraded")), "notional_traded": px(s.get("notionalTraded")),
            "open_interest": px(s.get("openInterest")), "current_px": px(s.get("currentPx"))}


def lines(path):
    """Yield lines of a multi-member gzip file; a member cut off mid-write ends the file."""
    raw = open(path, "rb").read()
    rest = b""
    while raw:
        d = zlib.decompressobj(31)
        try:
            chunk = d.decompress(raw)
        except zlib.error:
            break
        raw = d.unused_data
        chunk = rest + chunk
        *full, rest = chunk.split(b"\n")
        yield from full
    if rest:
        yield rest


class Sink:
    """Writes rows in batches to a temp file, renamed into place when complete."""
    def __init__(self, path, schema):
        self.path, self.schema, self.rows, self.writer, self.n = path, schema, [], None, 0

    def add(self, row):
        self.rows.append(row)
        if len(self.rows) >= BATCH:
            self.flush()

    def flush(self):
        if not self.rows:
            return
        if self.writer is None:
            os.makedirs(os.path.dirname(self.path), exist_ok=True)
            self.writer = pq.ParquetWriter(self.path + ".tmp", self.schema, compression="zstd")
        self.writer.write_table(pa.Table.from_pylist(self.rows, schema=self.schema))
        self.n += len(self.rows)
        self.rows = []

    def close(self):
        self.flush()
        if self.writer:
            self.writer.close()
            os.replace(self.path + ".tmp", self.path)
        return self.n


def build(hour):
    """hour = (date, HH, [raw files]). Returns counts."""
    date, hh, files = hour
    t0 = time.time()
    sinks = {"trades": Sink(os.path.join(OUT, "trades", date, f"{hh}.parquet"), TRADES),
             "book": Sink(os.path.join(OUT, "book", date, f"{hh}.parquet"), BOOK)}
    bad = 0
    for f in files:
        for line in lines(f):
            try:
                r = json.loads(line)
            except ValueError:
                bad += 1
                continue
            m = r["msg"]
            if "trade" in m:
                sinks["trades"].add(trade_row(r["recv"], m["trade"]))
            elif "marketData" in m:
                sinks["book"].add(book_row(r["recv"], m["marketData"]))
    n = {k: s.close() for k, s in sinks.items()}
    return f"{date} {hh}: {n['book']:>7} book, {n['trades']:>5} trades, {bad} bad lines, {time.time() - t0:.0f}s"


def hours(rebuild):
    """Finished UTC hours whose Parquet is missing or older than their raw files."""
    groups = {}
    for f in glob.glob(os.path.join(RAW, "*", "*.jsonl.gz")) + glob.glob(os.path.join(RAW, "*", "*", "*.jsonl.gz")):
        parts = os.path.normpath(f).split(os.sep)
        date, hh = parts[-2], parts[-1][:2]
        if re.fullmatch(r"\d{4}-\d{2}-\d{2}", date):
            groups.setdefault((date, hh), []).append(f)
    current = datetime.now(timezone.utc).strftime("%Y-%m-%d %H")
    todo = []
    for (date, hh), files in sorted(groups.items()):
        if f"{date} {hh}" >= current:
            continue
        outs = [os.path.join(OUT, c, date, f"{hh}.parquet") for c in ("trades", "book")]
        newest_in = max(os.path.getmtime(f) for f in files)
        if not rebuild and all(os.path.exists(o) and os.path.getmtime(o) > newest_in for o in outs):
            continue
        todo.append((date, hh, files))
    return todo


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--rebuild", action="store_true", help="rebuild hours that are already built")
    args = ap.parse_args()
    todo = hours(args.rebuild)
    print(f"{len(todo)} hours to build into {OUT}", flush=True)
    t0 = time.time()
    with Pool(WORKERS) as pool:
        for line in pool.imap_unordered(build, todo):
            print(line, flush=True)
    print(f"done in {time.time() - t0:.0f}s")


if __name__ == "__main__":
    main()
