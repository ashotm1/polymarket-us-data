#!/usr/bin/env python3
"""Turn recorded websocket hours into Parquet tables for analysis.

    .venv/Scripts/python.exe -m recorder.ws_to_parquet            all finished hours not yet built
    .venv/Scripts/python.exe -m recorder.ws_to_parquet --rebuild  rebuild everything
    .venv/Scripts/python.exe -m recorder.ws_to_parquet --watch    keep building, every hour
    .venv/Scripts/python.exe -m recorder.ws_to_parquet --resort   sort tables built before 2026-12-10 by market

--watch runs until stopped, normally windowless from recorder/run_parquet.pyw and
its Startup shortcut: it builds every finished hour not yet built, then again
five minutes after each UTC hour turns (by then the old hour's last minute has
been written), one hour at a time in its own process, so a failure here never
touches the recorders. An hour that fails is logged and left for the next
start. Logs: data/derived/ws/logs/build-<local date>.log, problems in
problems.log there.

The recorder (ws.py) keeps the server's messages untouched in
data/raw/ws/; that stays the original. This builds two tables per UTC hour in
data/derived/ws/ (gitignored there, rebuildable in minutes), and the same for the
up/down markets' own tree, data/updown/raw/ws/ into data/updown/derived/ws/:

  trades/<date>/<hour>.parquet   one row per fill
  book/<date>/<hour>.parquet     one row per book update, full depth as lists

Both are sorted by market (since 2026-12-10): a stable sort by slug, so each market's rows are one run, in the
order they arrived (the raw files' order), and rows without a slug come last; zstd level 9, row groups of 65,536
rows, so a read filtered to some markets decodes little else. A file is written once, when its hour is over
(rebuilt only when its raw files change). Why sorted: every reader wants the book by
market, and a file keyed by arrival hour is complete when the hour ends, so nothing waits or is rewritten; sorted,
the busiest hour (2026-11-10 16:00, 1.39M book rows) went from 82 MB to 41 MB. The sort takes up to SORT_ROWS rows
at a time, each run read from the hour's raw-order file with a filter: held whole, that hour peaked at 2.3 GB.
--resort sorted the hours built before (in place, each file replaced only by its complete sorted copy).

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

Reads both raw layouts, data/raw/ws/<channel>/<date>/<hour>.jsonl.* and the
first day's mixed data/raw/ws/<date>/<hour>.jsonl.*, in both formats: zstd
(.jsonl.zst, written since 2026-12-05, with the gzip hours before it
recompressed byte for byte) and gzip (.jsonl.gz). An hour can have several
parts (<hour>.1.jsonl.zst after a recorder restart), read in order
(storage.py).

Parsing happens in Arrow's C++ code, not in Python. Each gzip member (one
minute of the recorder's output), or ~16 MB of whole lines of a zstd file, is
decompressed and handed to
pyarrow.json.read_json with an explicit schema of only the fields the tables
use, so the multi-threaded C++ reader builds columns directly; price and size
strings become floats, times become microseconds, and the level lists are
rebuilt from flat arrays, all with Arrow compute kernels. Done line by line in
Python (json.loads, then a float() per price level) the same hour took ~45 s
on its own, ~42% of it in the per-level conversion and ~34% in json.loads;
this way it takes ~18 s, with decompression (~5 s, zlib) the floor. Eight busy
hours with 4 workers: ~262 s before, 113 s after (2026-10-22). The output was
checked identical, row by row and column by column, on three hours (one of the
first day's mixed layout). A member the C++ reader refuses (a malformed line)
goes through the old per-line path, which skips and counts bad lines, so the
tables are the same either way.
"""
# pyarrow.compute creates its functions (pc.if_else, pc.cast, ...) at import time, so static checkers
# cannot see them
# pyright: reportAttributeAccessIssue=false
import argparse
import glob
import json
import os
import re
import sys
import time
from datetime import datetime, timezone
from multiprocessing import Pool

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.json as pj
import pyarrow.parquet as pq

from polymarket.isotime import iso_micros
from runtime import ROOT
from runtime.logfile import LogFile
from runtime.process import keep_running, single_instance

from .storage import PART, gzip_members, part_of, zstd_pieces

RAW = os.path.join(ROOT, "data", "raw", "ws")
OUT = os.path.join(ROOT, "data", "derived", "ws")
UPDOWN = (os.path.join(ROOT, "data", "updown", "raw", "ws"), os.path.join(ROOT, "data", "updown", "derived", "ws"))
TREES = ((RAW, OUT), UPDOWN)       # (raw folder, tables' folder): the matches', the up/down markets' (recorder/ws.py)
LOGS = os.path.join(OUT, "logs")
EVERY, AFTER = 3600, 5 * 60   # --watch: build once an hour, this long after the UTC hour turns
BATCH = 10_000      # rows per write on the per-line path; full-depth lists make rows heavy, and RAM is tight
WORKERS = 3         # each holds a gzip hour file (a zstd one is read 256 KB at a time) and one parsed piece
                    # (3: the default pool size; 400-600 MB each with gzip)
ZST_PIECE = 16 << 20   # bytes of whole lines handed to the JSON reader at a time from a zstd file (a gzip
                       # member, one minute, averages ~12 MB and reaches ~100 MB in the busiest hours)
ROW_GROUP = 65_536     # rows per row group of a written table: a reader filtering one market skips the others
LEVEL = 9              # zstd level of the written tables (book 2.0x smaller sorted at 9 than as built before, 12-10)
SORT_ROWS = 250_000    # rows sorted at a time: the busiest hour (1.39M book rows) held whole peaked at 2.3 GB
ORDER = {b"order": b"slug, then arrival"}   # in each written table's schema metadata: how its rows are ordered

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

# what read_json parses out of each raw line; any other field is skipped
S = pa.string()
VALUE = pa.struct([("value", S)])
LEVELS = pa.list_(pa.struct([("px", VALUE), ("qty", S)]))
PARTY = pa.struct([("side", S), ("intent", S)])
RAW_LINE = pa.schema([
    ("recv", F),
    ("msg", pa.struct([
        ("marketData", pa.struct([
            ("marketSlug", S), ("state", S), ("transactTime", S), ("bids", LEVELS), ("offers", LEVELS),
            ("stats", pa.struct([("lastTradePx", VALUE), ("lastTradeQty", S), ("sharesTraded", S),
                                 ("notionalTraded", VALUE), ("openInterest", S), ("currentPx", VALUE)]))])),
        ("trade", pa.struct([
            ("marketSlug", S), ("price", VALUE), ("quantity", VALUE), ("tradeTime", S), ("id", S),
            ("state", S), ("maker", PARTY), ("taker", PARTY)])),
    ])),
])
READ = pj.ReadOptions(use_threads=True, block_size=8 << 20)
PARSE = pj.ParseOptions(explicit_schema=RAW_LINE, unexpected_field_behavior="ignore")
NO_TEXT, NO_NUMBER = pa.scalar(None, S), pa.scalar(None, F)
ENUM_PREFIX = "^(ORDER_SIDE_|ORDER_INTENT_)"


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


def field(a, *path):
    for name in path:
        a = pc.struct_field(a, name)
    return a


def number(a):
    """Strings to floats; "" and missing values become null, as px() does."""
    return pc.cast(pc.if_else(pc.equal(a, ""), NO_TEXT, a), F)


def enum(a, prefix):
    """Strip an enum prefix; "" becomes null, as short() and the state columns of the row functions do."""
    a = pc.replace_substring_regex(a, prefix, "")
    return pc.if_else(pc.equal(a, ""), NO_TEXT, a)


def micros(a):
    """ISO times to UTC microseconds with the nanoseconds cut off, as iso_micros does."""
    a = pc.if_else(pc.equal(a, ""), NO_TEXT, a)
    ns = pc.cast(pc.cast(a, pa.timestamp("ns", tz="UTC")), pa.int64())
    return pc.cast(pc.divide(ns, 1000), TS)


def levels(lists):
    """Book levels to (prices, sizes, best price, best size); a missing side is an empty list."""
    lengths = pc.fill_null(pc.list_value_length(lists), 0)
    offsets = pa.concat_arrays([pa.array([0], pa.int32()), pc.cast(pc.cumulative_sum(lengths), pa.int32())])
    flat = pc.list_flatten(lists)
    prices, sizes = number(field(flat, "px", "value")), number(field(flat, "qty"))
    has = pc.greater(lengths, 0)

    def best(values):
        if len(values) == 0:
            return pa.nulls(len(lists), F)
        return pc.if_else(has, pc.take(values, pc.if_else(has, offsets.slice(0, len(lists)), 0)), NO_NUMBER)

    return (pa.ListArray.from_arrays(offsets, prices), pa.ListArray.from_arrays(offsets, sizes),
            best(prices), best(sizes))


def book_table(t):
    """The book rows of a parsed chunk, as book_row would make them."""
    recv, d = t["recv"].combine_chunks(), field(t["msg"].combine_chunks(), "marketData")
    s = field(d, "stats")
    bid_px, bid_sz, best_bid, bid_qty = levels(field(d, "bids"))
    ask_px, ask_sz, best_ask, ask_qty = levels(field(d, "offers"))
    cols = {"recv": recv, "time": micros(field(d, "transactTime")), "slug": field(d, "marketSlug"),
            "state": enum(field(d, "state"), "^MARKET_STATE_"),
            "best_bid": best_bid, "best_ask": best_ask, "bid_qty": bid_qty, "ask_qty": ask_qty,
            "bid_px": bid_px, "bid_sz": bid_sz, "ask_px": ask_px, "ask_sz": ask_sz,
            "last_trade_px": number(field(s, "lastTradePx", "value")),
            "last_trade_qty": number(field(s, "lastTradeQty")),
            "shares_traded": number(field(s, "sharesTraded")),
            "notional_traded": number(field(s, "notionalTraded", "value")),
            "open_interest": number(field(s, "openInterest")),
            "current_px": number(field(s, "currentPx", "value"))}
    return pa.table([cols[f.name].cast(f.type) for f in BOOK], schema=BOOK)


def trade_table(t):
    """The trade rows of a parsed chunk, as trade_row would make them."""
    recv, d = t["recv"].combine_chunks(), field(t["msg"].combine_chunks(), "trade")
    cols = {"recv": recv, "time": micros(field(d, "tradeTime")), "slug": field(d, "marketSlug"),
            "price": number(field(d, "price", "value")), "qty": number(field(d, "quantity", "value")),
            "id": field(d, "id"), "state": enum(field(d, "state"), "^TRADE_STATE_"),
            "maker_side": enum(field(d, "maker", "side"), ENUM_PREFIX),
            "maker_intent": enum(field(d, "maker", "intent"), ENUM_PREFIX),
            "taker_side": enum(field(d, "taker", "side"), ENUM_PREFIX),
            "taker_intent": enum(field(d, "taker", "intent"), ENUM_PREFIX)}
    return pa.table([cols[f.name].cast(f.type) for f in TRADES], schema=TRADES)


def chunks(path):
    """(bytes, cut_off) for whole-line pieces of a raw file, then the unfinished last line if the file was cut
    off mid-write: a gzip file one member (a minute) at a time, a zstd file about ZST_PIECE bytes at a time.
    Where a file stops decompressing, the rest of it is skipped (storage.gzip_members, zstd_pieces)."""
    if path.endswith(".gz"):
        pieces, step = (data for data, _ in gzip_members(path)), 0
    else:
        pieces, step = (data for data, _ in zstd_pieces(path)), ZST_PIECE
    rest, held, size = b"", [], 0

    def cut():
        nonlocal rest, held, size
        data = rest + b"".join(held)
        held, size = [], 0
        at = data.rfind(b"\n") + 1
        data, rest = data[:at], data[at:]
        return data

    for data in pieces:
        if not data:
            continue
        held.append(data)
        size += len(data)
        if size >= step and (data := cut()):
            yield data, False
    if held and (data := cut()):
        yield data, False
    if rest:
        yield rest, True


def per_line(data, sinks):
    """The Python path, line by line, for what the C++ reader refuses. Returns the bad lines."""
    lines = data.split(b"\n")
    if data.endswith(b"\n"):
        lines.pop()
    bad = 0
    for line in lines:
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
    return bad


class Sink:
    """Writes to a temp file, renamed into place when complete: whole tables from the C++ path, rows
    from the per-line path in batches, in the raw order."""
    def __init__(self, path, schema):
        self.path, self.schema, self.rows, self.writer, self.n = path, schema, [], None, 0

    def add(self, row):
        self.rows.append(row)
        if len(self.rows) >= BATCH:
            self.flush()

    def add_table(self, table):
        self.flush()
        self.write(table)

    def flush(self):
        rows, self.rows = self.rows, []
        self.write(pa.Table.from_pylist(rows, schema=self.schema))

    def open(self):
        if self.writer is None:
            os.makedirs(os.path.dirname(self.path), exist_ok=True)
            self.writer = pq.ParquetWriter(self.path + ".tmp", self.schema, compression="zstd")
        return self.writer

    def write(self, table):
        if table.num_rows:
            self.open().write_table(table)
            self.n += table.num_rows

    def close(self):
        """An hour with no rows still gets a file (empty, with the schema), so it counts as built. The rows,
        written in raw order, are then sorted by market into the final file (sort_by_market)."""
        self.flush()
        self.open().close()
        sort_by_market(self.path + ".tmp", self.path)
        os.remove(self.path + ".tmp")
        return self.n


def slug_runs(slugs, limit):
    """The distinct slugs (nulls left out) in sorted order, cut into runs of at most `limit` rows each (a market with
    more rows than that is a run of its own)."""
    vc = pc.value_counts(slugs)
    vals, counts = vc.field("values"), vc.field("counts")
    keep = pc.is_valid(vals)
    vals, counts = vals.filter(keep), counts.filter(keep)
    order = pc.sort_indices(vals)
    runs, cur, n = [], [], 0
    for v, c in zip(vals.take(order).to_pylist(), counts.take(order).to_pylist()):
        if cur and n + c > limit:
            runs.append(cur)
            cur, n = [], 0
        cur.append(v)
        n += c
    if cur:
        runs.append(cur)
    return runs


def sort_by_market(src, dst):
    """Write src's rows to dst, stably sorted by slug: each market's rows in one run, in src's order (the arrival
    order), rows without a slug last; zstd at LEVEL, row groups of ROW_GROUP rows, ORDER in the schema metadata. The
    slugs are taken in runs of up to SORT_ROWS rows, each run read from src with a filter, so memory stays bounded
    however busy the hour. dst may be src: it is replaced only when the sorted copy is complete and holds every row.
    Returns the rows written."""
    with open(src, "rb") as fh:
        pf = pq.ParquetFile(fh)
        schema = pf.schema_arrow
        total = pf.metadata.num_rows
        slugs = pf.read(columns=["slug"]).column("slug").combine_chunks()
        runs: list = slug_runs(slugs, SORT_ROWS)
        if slugs.null_count:
            runs.append(None)
        tmp = dst + ".sorting"
        written = 0
        with pq.ParquetWriter(tmp, schema.with_metadata({**(schema.metadata or {}), **ORDER}),
                              compression="zstd", compression_level=LEVEL) as w:
            for run in runs:
                want = None if run is None else pa.array(run, pa.string())
                parts = []
                for b in pf.iter_batches(batch_size=ROW_GROUP):
                    s = b.column("slug")
                    sb = b.filter(pc.is_null(s) if want is None else pc.is_in(s, value_set=want))
                    if sb.num_rows:
                        parts.append(sb)
                if not parts:
                    continue
                t = pa.Table.from_batches(parts, schema=schema)
                if want is not None and len(run) > 1:
                    pos = pa.array(range(t.num_rows), pa.int64())
                    idx = pc.sort_indices(pa.table({"slug": t.column("slug"), "pos": pos}),
                                          sort_keys=[("slug", "ascending"), ("pos", "ascending")])
                    t = t.take(idx)
                w.write_table(t, row_group_size=ROW_GROUP)
                written += t.num_rows
    if written != total:
        os.remove(tmp)
        raise RuntimeError(f"{src}: sorted {written:,} rows of {total:,}")
    os.replace(tmp, dst)
    return written


def resort_one(path):
    t0 = time.time()
    return path, sort_by_market(path, path), time.time() - t0


def resort(workers=2):   # a busy hour's sort peaks at ~1.2 GB (2026-12-10), so 2 at a time on this laptop
    """Sort by market, in place, every built table not sorted yet (built before 2026-12-10, in arrival order: no
    ORDER in its schema metadata). A file is replaced only by its complete sorted copy (sort_by_market)."""
    todo = [p for c in ("book", "trades") for p in sorted(glob.glob(os.path.join(OUT, c, "*", "*.parquet")))
            if (pq.read_schema(p).metadata or {}).get(b"order") != ORDER[b"order"]]
    print(f"{len(todo)} tables to sort by market", flush=True)
    t0, rows = time.time(), 0
    with Pool(workers) as pool:
        for i, (path, n, s) in enumerate(pool.imap_unordered(resort_one, todo), 1):
            rows += n
            if i % 50 == 0 or i == len(todo) or s > 30:
                print(f"  {i}/{len(todo)} ({rows:,} rows, {time.time() - t0:.0f} s); last {os.path.relpath(path, OUT)} "
                      f"{n:,} rows in {s:.0f} s", flush=True)
    print(f"done: {len(todo)} tables, {rows:,} rows in {time.time() - t0:.0f} s", flush=True)


def build(hour, out=None):
    """hour = (date, HH, [raw files]), written under out (default OUT). Returns counts."""
    date, hh, files = hour
    out = out or OUT
    t0 = time.time()
    sinks = {"trades": Sink(os.path.join(out, "trades", date, f"{hh}.parquet"), TRADES),
             "book": Sink(os.path.join(out, "book", date, f"{hh}.parquet"), BOOK)}
    bad = slow = 0
    for f in files:
        for data, cut_off in chunks(f):
            if not cut_off:
                try:
                    t = pj.read_json(pa.BufferReader(data), read_options=READ, parse_options=PARSE)
                    is_trade = pc.is_valid(field(t["msg"], "trade"))
                    is_book = pc.and_(pc.is_valid(field(t["msg"], "marketData")), pc.invert(is_trade))
                    trades, book = trade_table(t.filter(is_trade)), book_table(t.filter(is_book))
                except pa.ArrowException:
                    slow += 1
                else:
                    sinks["trades"].add_table(trades)
                    sinks["book"].add_table(book)
                    continue
            bad += per_line(data, sinks)
    n = {k: s.close() for k, s in sinks.items()}
    return (f"{date} {hh}: {n['book']:>7} book, {n['trades']:>5} trades, {bad} bad lines, "
            + (f"{slow} pieces line by line, " if slow else "") + f"{time.time() - t0:.0f}s")


def raw_hours(raw=None):
    """{(date, HH): [raw files]} under raw (default RAW), over both layouts and both formats, each hour's files in
    reading order: by folder (the first day's mixed layout, then book, other, trades), then part (storage.next_part)."""
    raw = raw or RAW
    groups = {}
    for ext in ("gz", "zst"):
        for f in glob.glob(os.path.join(raw, "*", f"*.jsonl.{ext}")) + glob.glob(os.path.join(raw, "*", "*", f"*.jsonl.{ext}")):
            parts = os.path.normpath(f).split(os.sep)
            date, m = parts[-2], PART.match(parts[-1])
            if m and re.fullmatch(r"\d{4}-\d{2}-\d{2}", date):
                groups.setdefault((date, m.group(1)), []).append(f)
    return {k: sorted(v, key=lambda f: (os.path.dirname(f), part_of(os.path.basename(f)))) for k, v in groups.items()}


def hours(rebuild, raw=None, out=None):
    """Finished UTC hours under raw (default RAW) whose Parquet under out (default OUT) is missing or older than
    their raw files."""
    out = out or OUT
    groups = raw_hours(raw)
    current = datetime.now(timezone.utc).strftime("%Y-%m-%d %H")
    todo = []
    for (date, hh), files in sorted(groups.items()):
        if f"{date} {hh}" >= current:
            continue
        outs = [os.path.join(out, c, date, f"{hh}.parquet") for c in ("trades", "book")]
        newest_in = max(os.path.getmtime(f) for f in files)
        if not rebuild and all(os.path.exists(o) and os.path.getmtime(o) > newest_in for o in outs):
            continue
        todo.append((date, hh, files))
    return todo


def next_run(now):
    """Unix time of the next build in --watch: AFTER past the next UTC hour."""
    return (now - AFTER) // EVERY * EVERY + EVERY + AFTER


def finished(rebuild=False):
    """(hour, the folder its tables go to) of every finished hour to build, over TREES."""
    return [(h, out) for raw, out in TREES for h in hours(rebuild, raw, out)]


def build_job(job):
    hour, out = job
    return ("up/down " if out == UPDOWN[1] else "") + build(hour, out)


def watch():
    """Build every finished hour not yet built, then again each hour, until stopped."""
    log = LogFile(LOGS, "build", ("BUILT",)).write
    os.makedirs(OUT, exist_ok=True)
    lock = single_instance(os.path.join(OUT, "build.lock"))
    if lock is None:
        log("START", f"pid {os.getpid()}: another Parquet builder is already running, exiting")
        return
    failed = set()            # hours that raised; tried again only after a restart

    def run():
        log("START", f"pid {os.getpid()}, building into {OUT} every hour")
        while True:
            for h, out in finished():
                if (out, h[0], h[1]) in failed:
                    continue
                try:
                    log("BUILT", build_job((h, out)))
                except Exception as e:
                    failed.add((out, h[0], h[1]))
                    log("ERROR", f"{h[0]} {h[1]} into {out}: {type(e).__name__}: {str(e)[:300]}; skipped until restart")
            pa.default_memory_pool().release_unused()
            nxt = next_run(time.time())
            while time.time() < nxt:       # short sleeps, so a laptop sleep or a clock jump is caught up on
                time.sleep(min(60.0, max(1.0, nxt - time.time())))

    keep_running(run, crashed=lambda tb: log("ERROR", "Parquet builder crashed, restarting in 30 s: " + tb),
                 stopped=lambda: log("STOP", "Parquet builder stopped"))


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--rebuild", action="store_true", help="rebuild hours that are already built")
    ap.add_argument("--watch", action="store_true", help="keep building: every finished hour, then each hour")
    ap.add_argument("--resort", action="store_true", help="sort the tables built before 2026-12-10 by market")
    args = ap.parse_args()
    if args.watch:
        watch()
        return
    if args.resort:
        lock = single_instance(os.path.join(OUT, "build.lock"))
        if lock is None:
            sys.exit("the Parquet builder is running (build.lock): stop it first")
        resort()
        return
    todo = finished(args.rebuild)
    print(f"{len(todo)} hours to build into {' and '.join(out for _, out in TREES)}", flush=True)
    t0 = time.time()
    with Pool(WORKERS) as pool:
        for line in pool.imap_unordered(build_job, todo):
            print(line, flush=True)
    print(f"done in {time.time() - t0:.0f}s")


if __name__ == "__main__":
    main()
