"""The level columns of each book hour stored once, so a reader does not compute them from the depth lists again.

Measured 2026-12-10 on a real 60-match market_stats job (research/build_bench/layer_measure.py): its book loaded in
2.3 s with the level columns computed from the hour files sorted by market, 0.5 s with them stored, the same frames;
the job took 5.1 s against 3.7 s. The hour files stay what the recorder received; the computed numbers live here, so a
change to their definitions rebuilds this cache (minutes) and never the book.

Layout: data/derived/book_levels/<date>/<hour>.parquet, one per hour file of the book (files.WS_BOOK).
  rows      the hour file's OPEN messages, in its order (sorted by market, each market in arrival order)
  columns   slug, then levels.LEVEL_COLS
  metadata  stamp: the level code's hash and FORMAT (stamp()); source: the hour file's size and modification time
            when it was read (source_id)
A cache file is used only when its stamp is the current code's and its source is the hour file as it is now (valid);
otherwise read.load_book computes the columns, so a stale cache never gives a wrong number, only a slower read.
Built by derive/book_levels (the evening run), one worker per hour file; each hour is read in row-group batches,
since every level column depends only on its own message.
"""
import glob
import os
import re

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from runtime import ROOT

from . import files, levels

CACHE = os.path.join(ROOT, "data", "derived", "book_levels")
FORMAT = 1                   # bump when the cache's rows, columns or metadata change
ROW_GROUP = 65_536
LEVEL = 9


def stamp():
    return f"{levels.stamp()}-{FORMAT}"


def cache_path(path):
    """The cache file of a book hour file."""
    return os.path.join(CACHE, os.path.relpath(path, files.WS_BOOK))


def source_id(path):
    st = os.stat(path)
    return f"{st.st_size} {st.st_mtime_ns}"


def meta(cpath):
    try:
        md = pq.read_schema(cpath).metadata or {}
    except (OSError, pa.ArrowInvalid):
        return {}
    return {k.decode(): v.decode() for k, v in md.items()}


def valid(path, code=None):
    """Whether the cache file of this hour file holds its level columns as the current code computes them."""
    m = meta(cache_path(path))
    return m.get("stamp") == (code or stamp()) and m.get("source") == source_id(path)


def write(path):
    """Write the cache file of one hour file (through a temporary file). Returns the OPEN rows written, or None when
    the hour file changed while it was read (left for the next build)."""
    before = source_id(path)
    out = cache_path(path)
    os.makedirs(os.path.dirname(out), exist_ok=True)
    schema = pa.schema([("slug", pa.string())] + [(c, pa.float64()) for c in levels.LEVEL_COLS],
                       metadata={"stamp": stamp(), "source": before})
    n = 0
    with open(path, "rb") as fh, pq.ParquetWriter(out + ".tmp", schema, compression="zstd",
                                                  compression_level=LEVEL) as w:
        for b in pq.ParquetFile(fh).iter_batches(batch_size=ROW_GROUP, columns=levels.BOOK_COLS):
            t = pa.Table.from_batches([b])
            t = t.filter(pc.equal(t.column("state"), "OPEN"))
            if not t.num_rows:
                continue
            d = levels.level_rows(t)
            w.write_table(pa.table([t.column("slug").cast(pa.string())] + [pa.array(d[c], pa.float64())
                                                                           for c in levels.LEVEL_COLS], schema=schema))
            n += t.num_rows
    if source_id(path) != before:
        os.remove(out + ".tmp")
        return None
    os.replace(out + ".tmp", out)
    return n


def orphans():
    """Cache files (in date folders only) whose hour file is gone."""
    have = [p for p in glob.glob(os.path.join(CACHE, "*", "*.parquet"))
            if re.fullmatch(r"\d{4}-\d{2}-\d{2}", os.path.basename(os.path.dirname(p)))]
    return [p for p in have if not os.path.exists(os.path.join(files.WS_BOOK, os.path.relpath(p, CACHE)))]
