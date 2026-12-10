"""The level columns of each websocket book hour, stored once (the cache of orderbook.cache), so readers do not
compute them from the depth lists again.

    python -m derive.book_levels build            # cache files missing or stale: new hours, changed hours, new code
    python -m derive.book_levels check [--n 12]   # random hours: frames through the cache equal to computed ones

The evening run builds it before market_stats. An hour's cache file is written once and used only while it matches
its hour file and the level code (orderbook.cache.valid); a stale one is written again here, and until then
orderbook.read computes the columns, so nothing reads a wrong number in between.

Until 2026-12-10 this module wrote the book by market into one file per close day, with the markets that closed late
added the next night. That rewrite of a day file ran out of memory on 12-08 and 12-09, and a close day is complete
only 2 days after it ends. The hour files are now sorted by market as they are written (recorder/ws_to_parquet.py),
so they are the book by market, and this module keeps only the computed columns (notes/book_layer_plan.md).
"""
import argparse
import os
import time
from multiprocessing import Pool

import numpy as np
import pyarrow.parquet as pq

from orderbook import cache, files
from orderbook.read import book_hour, hour_rows

WORKERS = 3


def log(msg):
    print(f"[{time.strftime('%H:%M:%S')}] {msg}", flush=True)


def write_one(job):
    """One hour's cache file, in a worker. The folders come with the job: a worker process starts fresh, so it would
    not see them changed in the parent (a test's temporary folders)."""
    path, files.WS_BOOK, cache.CACHE = job
    t0 = time.time()
    return path, cache.write(path), time.time() - t0


def build(workers=WORKERS):
    """Write the cache file of every book hour whose cache is missing or stale; remove those whose hour is gone."""
    t0 = time.time()
    code = cache.stamp()
    paths = [os.path.join(files.WS_BOOK, r) for r in files.source_files()]
    todo = [p for p in paths if not cache.valid(p, code)]
    gone = cache.orphans()
    for p in gone:
        os.remove(p)
    if gone:
        log(f"book_levels: {len(gone)} cache files removed (their hour files are gone): {gone[:3]}")
    if not todo:
        log(f"book_levels: all {len(paths):,} hour files cached")
        return
    log(f"book_levels: {len(todo):,} of {len(paths):,} hour files to cache (code {code})")
    rows, changed = 0, []
    with Pool(workers) as pool:
        jobs = [(p, files.WS_BOOK, cache.CACHE) for p in todo]
        for i, (path, n, s) in enumerate(pool.imap_unordered(write_one, jobs), 1):
            if n is None:
                changed.append(os.path.relpath(path, files.WS_BOOK))
            else:
                rows += n
            if i % 100 == 0 or i == len(todo):
                log(f"  {i:,}/{len(todo):,} hour files, {rows:,} OPEN rows ({time.time() - t0:.0f} s)")
    if changed:
        log(f"book_levels: {len(changed)} hour files changed while read, left for the next build: {changed[:3]}")
    log(f"book_levels: {len(todo) - len(changed):,} hour files cached, {rows:,} rows ({time.time() - t0:.0f} s)")


def check(n=12, seed=7, markets=40):
    """Random cached hours: for up to `markets` random markets of each, the frame read through the cache against the
    one computed from the depth lists. Prints the result and returns the hours that differ."""
    rng = np.random.default_rng(seed)
    code = cache.stamp()
    paths = [p for p in (os.path.join(files.WS_BOOK, r) for r in files.source_files()) if cache.valid(p, code)]
    bad = []
    for path in rng.choice(paths, min(n, len(paths)), replace=False):
        slugs = sorted(s for s in pq.read_table(path, columns=["slug"]).column("slug").unique().to_pylist() if s)
        pick = list(rng.choice(slugs, min(markets, len(slugs)), replace=False)) if slugs else []
        a, b = hour_rows(path, pick, code), book_hour((path, pick))
        same = (a is None and b is None) or (a is not None and b is not None and a.equals(b))
        if not same:
            bad.append(os.path.relpath(path, files.WS_BOOK))
    log(f"check: {min(n, len(paths)) - len(bad)} of {min(n, len(paths))} cached hours give the computed frames"
        + (f"; differing: {bad}" if bad else ""))
    return bad


def main():
    ap = argparse.ArgumentParser(description=(__doc__ or "").split("\n")[0])
    sub = ap.add_subparsers(dest="cmd", required=True)
    b = sub.add_parser("build")
    b.add_argument("--workers", type=int, default=WORKERS)
    c = sub.add_parser("check")
    c.add_argument("--n", type=int, default=12)
    c.add_argument("--seed", type=int, default=7)
    a = ap.parse_args()
    if a.cmd == "build":
        build(workers=a.workers)
    else:
        check(a.n, a.seed)


if __name__ == "__main__":
    main()
