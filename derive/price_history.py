"""Pack the minute price history into one Parquet file per sport and month.

data/raw/price_history/ holds one gzipped API response per market (fetch_price_history.py): about 176k
small files, so every pass over them spends minutes opening files. This writes the same points as tables:

  data/derived/price_history/<sport>/<YYYY-MM>.parquet

one row per point: slug, time (the unix second the point is labelled with), long, short. Values are
exactly the API's: long = YES ask, short = 1 - YES bid, the book at the end of the labelled minute;
settled points are 1 and 0. Nothing is cleaned, filtered or deduplicated, so whatever reads the raw files
can read these instead. The month is the raw folder's (the market's scheduled start), and rows run slug by
slug, each in time order.

A month is rebuilt when its table is missing or older than its raw folder or any file in it (a refetch
replaces a file), so a re-run after a download redoes only the months that changed; --all rebuilds every
month. Run it while no price-history fetch is running: a file written during a build can be missed. Each
month is written in batches of files, so a worker holds one batch, not a whole month (a busy tennis month
has tens of millions of points). The raw files stay the source of truth; the tables are rebuilt from them
and are not in git.
"""
import gzip
import json
import os
import sys
import time
from multiprocessing import Pool

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

from derive import data

RAW = data(os.path.join("raw", "price_history"))
OUT = data(os.path.join("derived", "price_history"))
WORKERS = 3    # each holds one batch; RAM, not cores, sets the limit on this laptop (3: the default pool size)
BATCH = 500    # files per row group
SCHEMA = pa.schema([("slug", pa.string()), ("time", pa.int64()),
                    ("long", pa.float64()), ("short", pa.float64())])


def months():
    """(sport, month, folder, newest mtime of the folder and its files) for every raw month folder."""
    for sport in sorted(os.listdir(RAW)):
        sport_dir = os.path.join(RAW, sport)
        if not os.path.isdir(sport_dir):
            continue    # fetch.log, index.csv
        for month in sorted(os.listdir(sport_dir)):
            folder = os.path.join(sport_dir, month)
            with os.scandir(folder) as entries:
                newest = max((e.stat().st_mtime for e in entries), default=0.0)
            yield sport, month, folder, max(newest, os.path.getmtime(folder))


def target(sport, month):
    return os.path.join(OUT, sport, month + ".parquet")


def stale(job):
    sport, month, _, newest = job
    out = target(sport, month)
    return not os.path.exists(out) or os.path.getmtime(out) < newest


def read_batch(folder, names):
    slugs, times, longs, shorts = [], [], [], []
    for name in names:
        path = os.path.join(folder, name)
        with gzip.open(path) as f:
            history = json.loads(f.read())["history"]
        n = len(history)
        try:
            times.append(np.fromiter((p["timestamp"] for p in history), np.int64, n))
            longs.append(np.fromiter((p["longPrice"] for p in history), np.float64, n))
            shorts.append(np.fromiter((p["shortPrice"] for p in history), np.float64, n))
        except (KeyError, TypeError, ValueError) as e:
            raise ValueError(f"{path}: {e!r}") from e
        slugs.extend([name[:-len(".json.gz")]] * n)
    return pa.table([pa.array(slugs, pa.string()), pa.array(np.concatenate(times)),
                     pa.array(np.concatenate(longs)), pa.array(np.concatenate(shorts))], schema=SCHEMA)


def build(job):
    sport, month, folder, _ = job
    names = sorted(n for n in os.listdir(folder) if n.endswith(".json.gz"))    # skips a fetch's .tmp
    out = target(sport, month)
    os.makedirs(os.path.dirname(out), exist_ok=True)
    rows = 0
    with pq.ParquetWriter(out + ".tmp", SCHEMA, compression="zstd") as writer:
        for i in range(0, len(names), BATCH):
            table = read_batch(folder, names[i:i + BATCH])
            writer.write_table(table)
            rows += len(table)
    os.replace(out + ".tmp", out)
    return sport, month, len(names), rows


if __name__ == "__main__":
    t0 = time.time()
    every = list(months())
    jobs = every if "--all" in sys.argv else [j for j in every if stale(j)]
    print(f"{len(jobs)} of {len(every)} sport-months to build with {WORKERS} processes", flush=True)
    markets = points = 0
    with Pool(WORKERS) as pool:
        for i, (sport, month, n, rows) in enumerate(pool.imap_unordered(build, jobs), 1):
            markets += n
            points += rows
            print(f"[{time.time() - t0:4.0f}s] {i}/{len(jobs)} {sport}/{month}: {n:,} markets, "
                  f"{rows:,} points", flush=True)
    print(f"DONE: {markets:,} markets, {points:,} points, {time.time() - t0:.0f}s -> {OUT}", flush=True)
