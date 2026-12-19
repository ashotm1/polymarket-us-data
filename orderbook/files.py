"""The book's hour files, data/derived/ws/book/<date>/<hour>.parquet (recorder/ws_to_parquet.py), found by the
arrival times they hold; the recorder's silences; which markets' books are complete.

A file's name is not its span: files go by write time (recorder/storage.py), so a file holds the end of the hour
before, and after a stalled flush much more (on 2026-10-21 the 23:00 file holds arrivals from 17:27; the 18:00-22:00
files do not exist). book_index reads each file's arrival span from its Parquet statistics (no data read).

The index (data/derived/ws/index/, rebuildable): what each hour file holds, scanned once per file and again when its
size or modification time changes: files.parquet (size, modification time, rows, arrival span lo-hi),
file_markets.parquet (per file and market: rows, OPEN rows, arrival span, first OPEN time, the first EXPIRED or CLOSED
message), gaps.parquet (the recorder's silences of over GAP_S inside each file).

A market's book is complete (market_table, done) when:
  - closed: its first EXPIRED or CLOSED message arrived at least GRACE before the newest arrival on disk. Of 186,600
    markets with such a message, 10 had an OPEN message after it, at most 31 min later (2026-12-07). HALTED is a
    pause, not a close: 984 of 1,534 halted markets closed later.
  - stale: no close message (1,796 of 189,380 markets: the recorder was down when they closed, or they are still
    open), and no message of any state for STALE: closed at its last message.
Moved from derive/book_levels.py on 2026-12-10.
"""
import glob
import os
import time
from multiprocessing import Pool

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from runtime import ROOT

WS_BOOK = os.path.join(ROOT, "data", "derived", "ws", "book")
INDEX = os.path.join(ROOT, "data", "derived", "ws", "index")
GAP_S = 60.0                 # s with no book message in any market = the recorder was down
GRACE = 3600.0               # s after a market's close message before its book counts as complete
STALE = 2 * 86400.0          # s with no message before a market without a close message counts as closed
CLOSE_STATES = ("EXPIRED", "CLOSED")
WORKERS = 3
SCAN_COLS = ["recv", "time", "slug", "state"]
FILE_COLS = ["file", "size", "mtime_ns", "rows", "lo", "hi"]
FM_COLS = ["file", "slug", "rows", "open_rows", "recv_min", "recv_max", "t_min", "close_recv", "close_state"]


def log(msg):
    print(f"[{time.strftime('%H:%M:%S')}] {msg}", flush=True)


def write_table(df, path):
    """Through a temporary file, so a stopped run leaves the old table (derive.write_parquet's rule; a package
    does not import derive)."""
    df.to_parquet(path + ".tmp", index=False)
    os.replace(path + ".tmp", path)


def book_index():
    """Every book hour file with the first and last arrival time (`recv`) it holds, from the Parquet statistics."""
    rows = []
    for path in sorted(glob.glob(os.path.join(WS_BOOK, "*", "*.parquet"))):
        md = pq.ParquetFile(path).metadata
        i = md.schema.to_arrow_schema().get_field_index("recv")
        st = [md.row_group(g).column(i).statistics for g in range(md.num_row_groups)]
        st = [s for s in st if s is not None and s.has_min_max]
        if st:
            rows.append((path, min(s.min for s in st), max(s.max for s in st)))
    return pd.DataFrame(rows, columns=["path", "lo", "hi"])


def read_rows(path, columns, slugs, open_only=False):
    """The rows of these markets (and only OPEN messages with open_only) from one Parquet file with a slug column, in
    the file's order. Only the row groups whose slug range holds a wanted market are decoded (in a file sorted by
    market, few); the filter is applied in memory, so the order is the file's for certain (the per-hour cache relies
    on it to line up with its hour file)."""
    want = sorted(set(slugs))
    pf = pq.ParquetFile(path)
    if not want:
        return pf.schema_arrow.empty_table().select(list(columns))
    keys = np.array(want)
    md = pf.metadata
    i = pf.schema_arrow.get_field_index("slug")
    groups = []
    for g in range(md.num_row_groups):
        st = md.row_group(g).column(i).statistics
        if st is None or not st.has_min_max:
            groups.append(g)
            continue
        k = int(np.searchsorted(keys, st.min))
        if k < len(want) and want[k] <= st.max:
            groups.append(g)
    cols = list(dict.fromkeys(list(columns) + ["slug"] + (["state"] if open_only else [])))
    t = pf.read_row_groups(groups, columns=cols) if groups else pf.schema_arrow.empty_table().select(cols)
    mask = pc.is_in(t.column("slug"), value_set=pa.array(want, pa.string()))
    if open_only:
        mask = pc.and_(mask, pc.equal(t.column("state"), "OPEN"))
    return t.filter(mask).select(list(columns))


def book_files(index, a, b):
    """The files holding the book messages that arrived from an hour before a (the state in force at a can date
    from then) to b."""
    return index[(index.hi >= a - 3600) & (index.lo <= b)]


def scan_file(job):
    """(file row, per-market rows, gaps) of one hour file: job = (book root, file)."""
    root, rel = job
    path = os.path.join(root, rel)
    st = os.stat(path)
    t = pq.read_table(path, columns=SCAN_COLS)
    if not t.num_rows:
        return (rel, st.st_size, st.st_mtime_ns, 0, np.nan, np.nan), None, None
    recv = np.asarray(t.column("recv").to_numpy(), float)
    s = np.unique(recv[~np.isnan(recv)])
    i = np.flatnonzero(np.diff(s) > GAP_S)
    gaps = pd.DataFrame({"file": rel, "gap_start": s[i], "gap_end": s[i + 1]})
    tm = t.column("time").combine_chunks()
    unit = {"s": 1, "ms": 1e3, "us": 1e6, "ns": 1e9}[tm.type.unit]
    d = pd.DataFrame({"slug": t.column("slug").to_numpy(zero_copy_only=False), "recv": recv,
                      "t": tm.cast(pa.int64()).to_numpy() / unit,
                      "state": t.column("state").to_numpy(zero_copy_only=False)})
    out = d.groupby("slug", sort=True).agg(rows=("recv", "size"), recv_min=("recv", "min"), recv_max=("recv", "max"))
    op = d[d.state == "OPEN"].groupby("slug").agg(open_rows=("t", "size"), t_min=("t", "min"))
    cl = d[d.state.isin(CLOSE_STATES)].sort_values("recv", kind="stable").groupby("slug").agg(
        close_recv=("recv", "first"), close_state=("state", "first"))
    out = out.join(op).join(cl).reset_index()
    out["open_rows"] = out.open_rows.fillna(0).astype("int64")
    out.insert(0, "file", rel)
    return (rel, st.st_size, st.st_mtime_ns, t.num_rows, float(s[0]), float(s[-1])), out[FM_COLS], gaps


def read_index():
    """(files, file_markets, gaps) as last written, empty frames when there is no index yet."""
    def read(name, cols):
        p = os.path.join(INDEX, name)
        return pd.read_parquet(p) if os.path.exists(p) else pd.DataFrame(columns=cols)
    return (read("files.parquet", FILE_COLS), read("file_markets.parquet", FM_COLS),
            read("gaps.parquet", ["file", "gap_start", "gap_end"]))


def source_files():
    return sorted(os.path.relpath(p, WS_BOOK).replace(os.sep, "/")
                  for p in glob.glob(os.path.join(WS_BOOK, "*", "*.parquet")))


def update_index(workers=WORKERS):
    """Scan the hour files not in the index or changed since (size or modification time); returns the index."""
    os.makedirs(INDEX, exist_ok=True)
    files, fm, gaps = read_index()
    rels = source_files()
    known = {r.file: (int(r.size), int(r.mtime_ns)) for r in files.itertuples()}
    todo = []
    for rel in rels:
        st = os.stat(os.path.join(WS_BOOK, rel))
        if known.get(rel) != (st.st_size, st.st_mtime_ns):
            todo.append(rel)
    changed = [r for r in todo if r in known]
    if changed:
        log(f"index: {len(changed)} hour files changed since they were scanned (rebuilt from their raw files, or "
            f"sorted): scanned again: {changed[:5]}")
    if todo:
        t0 = time.time()
        with Pool(workers) as pool:
            res = pool.map(scan_file, [(WS_BOOK, r) for r in todo], chunksize=4)
        drop = set(todo)
        files = pd.concat([files[~files.file.isin(drop)], pd.DataFrame([r[0] for r in res], columns=FILE_COLS)],
                          ignore_index=True)
        fm = pd.concat([fm[~fm.file.isin(drop)]] + [r[1] for r in res if r[1] is not None], ignore_index=True)
        gaps = pd.concat([gaps[~gaps.file.isin(drop)]] + [r[2] for r in res if r[2] is not None], ignore_index=True)
        log(f"index: {len(todo)} hour files scanned ({time.time() - t0:.0f} s)")
    gone = set(files.file) - set(rels)
    if gone:
        log(f"WARNING {len(gone)} indexed hour files are gone from disk: {sorted(gone)[:5]}")
        files, fm, gaps = files[~files.file.isin(gone)], fm[~fm.file.isin(gone)], gaps[~gaps.file.isin(gone)]
    if todo or gone:
        files = files.sort_values("file").reset_index(drop=True)
        fm = fm.sort_values(["file", "slug"]).reset_index(drop=True)
        gaps = gaps.sort_values(["file", "gap_start"]).reset_index(drop=True)
        write_table(files, os.path.join(INDEX, "files.parquet"))
        write_table(fm, os.path.join(INDEX, "file_markets.parquet"))
        write_table(gaps, os.path.join(INDEX, "gaps.parquet"))
    return files, fm, gaps


def recorder_gaps(days):
    """Stretches of over GAP_S with no book message in any market, from the hour files of these UTC days (date
    folders) and the day either side: the silences inside each file (the index) and those between a file's last
    arrival and the next file's first. By our arrival time `recv`, not the exchange's: a message repeating an
    unchanged book carries the time of the book's last change (0.14% of messages over 60 s old, some over a day),
    which fakes long silences. Scans the files new since the last index update first."""
    files, _, gaps = update_index()
    want = set(pd.date_range(pd.Timestamp(days[0]) - pd.Timedelta(days=1),
                             pd.Timestamp(days[-1]) + pd.Timedelta(days=1)).strftime("%Y-%m-%d"))
    files = files[files.file.str[:10].isin(want) & (files.rows > 0)].sort_values("file")
    inner = {k: list(zip(g.gap_start, g.gap_end)) for k, g in gaps.groupby("file", sort=False)}
    out: list = []
    prev = None
    for f in files.itertuples():
        if prev is not None and f.lo - prev > GAP_S:
            out.append((prev, f.lo))
        out.extend(inner.get(f.file, []))
        prev = f.hi if prev is None else max(prev, f.hi)
    return pd.DataFrame(sorted(out), columns=["gap_start", "gap_end"])


def uptime(gs, ge):
    """G(x): seconds of recorder uptime from the epoch to x (the gaps gs-ge, as from recorder_gaps, taken out).
    Moved here from the match tables' code on 2026-12-19."""
    lens = ge - gs
    cum = np.r_[0.0, np.cumsum(lens)]

    def G(x):
        x = np.asarray(x, float)
        if not len(gs):
            return x
        i = np.searchsorted(gs, x, side="right") - 1
        ii = np.maximum(i, 0)
        lost = np.where(i < 0, 0.0, cum[ii] + np.clip(x - gs[ii], 0, lens[ii]))
        return x - lost
    return G


def overlap(gs, ge, a, b):
    """Seconds of [a, b] inside the gaps gs-ge."""
    return float(np.clip(np.minimum(ge, b) - np.maximum(gs, a), 0, None).sum())


def market_table(files, fm):
    """One row per market in the index: rows, OPEN rows, arrival span, first OPEN time, hour files, the close (the
    first EXPIRED or CLOSED arrival, or the last arrival when stale), close_state, and whether its book is complete
    (done)."""
    newest = float(files.hi.max())
    g = fm.groupby("slug")
    m = g.agg(rows=("rows", "sum"), open_rows=("open_rows", "sum"), recv_min=("recv_min", "min"),
              recv_max=("recv_max", "max"), t_min=("t_min", "min"), files=("file", "size"))
    c = fm.dropna(subset=["close_recv"]).sort_values("close_recv", kind="stable").groupby("slug").agg(
        close=("close_recv", "first"), close_state=("close_state", "first"))
    m = m.join(c)
    closed = m.close.notna() & (m.close <= newest - GRACE)
    stale = m.close.isna() & (m.recv_max <= newest - STALE)
    m.loc[stale, "close"] = m.recv_max[stale]
    m.loc[stale, "close_state"] = "stale"
    m["done"] = closed | stale
    return m


def complete_markets(workers=WORKERS):
    """The slugs whose book is complete (market_table), after scanning the hour files new since the last update."""
    files, fm, _ = update_index(workers)
    if not len(files) or not len(fm):
        return set()
    m = market_table(files, fm)
    return set(m.index[m.done])
