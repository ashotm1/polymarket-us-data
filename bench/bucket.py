"""Reading the same files from the provider's bucket (object storage in the same region) and from the machine's own
disk (the server trial's test 2).

    python -m bench.bucket --day 2026-12-15 [--upload] [--repeat 3]

For each hour of the day, read the same way from both places, disk and bucket in turn:
- raw_whole: the raw book hour file, whole (one sequential read: throughput).
- parquet_cols: two columns (slug, recv) of the hour's book table (a few ranged reads: throughput and latency).
- parquet_market: one market's rows of that table, through the row groups that hold it (small ranged reads, mostly
  latency: the pattern of reading one market's book).
Before each disk read the file is dropped from the kernel's page cache (posix_fadvise DONTNEED), so the disk is
read, not memory. The book tables are those in data/derived/ws/book/<day>: build them first on the server
(`-m recorder.ws_to_parquet`).

One row per read into data/bench/bucket.csv: time, source (disk or bucket), kind, hour, mb (the raw file's bytes; for
the Parquet reads, the size of the table read, decoded), seconds; the medians are printed.

The bucket's address and keys come from the environment (~/app/secrets.env on the server): BUCKET_ENDPOINT (the
provider's S3 host for the region, without https://), BUCKET_REGION, BUCKET_NAME, BUCKET_KEY_ID, BUCKET_SECRET.
--upload first copies the day's raw book files and book tables into the bucket, at their paths under data/.
"""
import argparse
import csv
import glob
import os
import statistics
import sys
import time
from collections.abc import Callable
from datetime import datetime, timezone
from typing import Any

import pyarrow.fs as pafs
import pyarrow.parquet as pq

from runtime import ROOT

DATA = os.path.join(ROOT, "data")
OUT = os.path.join(DATA, "bench")


def bucket() -> tuple[Any, str]:
    """(the bucket's filesystem, its name) from the environment."""
    env = os.environ
    fs = pafs.S3FileSystem(access_key=env["BUCKET_KEY_ID"], secret_key=env["BUCKET_SECRET"],
                           region=env["BUCKET_REGION"], endpoint_override=env["BUCKET_ENDPOINT"], scheme="https")
    return fs, env["BUCKET_NAME"]


def drop_cache(path: str) -> None:
    """Make the next read of the file come from the disk (Linux; elsewhere nothing happens)."""
    if sys.platform == "win32":
        return
    fd = os.open(path, os.O_RDONLY)
    try:
        os.posix_fadvise(fd, 0, 0, os.POSIX_FADV_DONTNEED)
    finally:
        os.close(fd)


def day_files(day: str) -> list[tuple[str, str, str]]:
    """(hour, raw book file, book table) for each hour of the day held in both forms, as paths under data/."""
    out = []
    for raw in sorted(glob.glob(os.path.join(DATA, "raw", "ws", "book", day, "[0-9][0-9].jsonl.zst"))):
        hh = os.path.basename(raw)[:2]
        table = os.path.join(DATA, "derived", "ws", "book", day, f"{hh}.parquet")
        if os.path.exists(table):
            out.append((hh, os.path.relpath(raw, DATA).replace(os.sep, "/"),
                        os.path.relpath(table, DATA).replace(os.sep, "/")))
    return out


def readers(fs: Any, name: str, raw: str, table: str, slug: str) -> dict[str, dict[str, Callable[[], int]]]:
    """{kind: {source: a read returning the bytes it read}} for one hour."""
    local = {p: os.path.join(DATA, p) for p in (raw, table)}
    remote = {p: f"{name}/data/{p}" for p in (raw, table)}

    def whole_disk() -> int:
        drop_cache(local[raw])
        with open(local[raw], "rb") as f:
            return len(f.read())

    def whole_bucket() -> int:
        with fs.open_input_stream(remote[raw], compression=None) as f:   # the default unpacks .zst
            return len(f.read())

    def table_read(where: str, **kw: Any) -> Callable[[], int]:
        def go() -> int:
            if where == "disk":
                drop_cache(local[table])
                t = pq.read_table(local[table], **kw)
            else:
                t = pq.read_table(remote[table], filesystem=fs, **kw)
            return int(t.nbytes)
        return go

    market = {"columns": ["slug", "recv", "best_bid", "best_ask"], "filters": [("slug", "==", slug)]}
    return {"raw_whole": {"disk": whole_disk, "bucket": whole_bucket},
            "parquet_cols": {w: table_read(w, columns=["slug", "recv"]) for w in ("disk", "bucket")},
            "parquet_market": {w: table_read(w, **market) for w in ("disk", "bucket")}}


def main() -> None:
    ap = argparse.ArgumentParser(description=(__doc__ or "").split("\n")[0])
    ap.add_argument("--day", required=True, help="the UTC day whose files to read (YYYY-MM-DD)")
    ap.add_argument("--upload", action="store_true", help="copy the day's files into the bucket first")
    ap.add_argument("--repeat", type=int, default=3, help="reads of each file from each place (default 3)")
    a = ap.parse_args()
    fs, name = bucket()
    hours = day_files(a.day)
    if not hours:
        raise SystemExit(f"no hour of {a.day} has both its raw book file and its book table on this machine")
    if a.upload:
        t0 = time.time()
        for _, raw, table in hours:
            for p in (raw, table):
                pafs.copy_files(os.path.join(DATA, p), f"{name}/data/{p}", source_filesystem=pafs.LocalFileSystem(),
                                destination_filesystem=fs)
        print(f"uploaded {2 * len(hours)} files in {time.time() - t0:.0f} s", flush=True)
    os.makedirs(OUT, exist_ok=True)
    path = os.path.join(OUT, "bucket.csv")
    new = not os.path.exists(path)
    rows: list[dict[str, Any]] = []
    with open(path, "a", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=["time", "source", "kind", "hour", "mb", "seconds"])
        if new:
            w.writeheader()
        for hh, raw, table in hours:
            slug = pq.read_table(os.path.join(DATA, table), columns=["slug"]).column(0)[0].as_py()
            for kind, by_source in readers(fs, name, raw, table, slug).items():
                for _ in range(a.repeat):
                    for source, read in by_source.items():
                        t0 = time.perf_counter()
                        n = read()
                        row = {"time": datetime.now(timezone.utc).isoformat(timespec="seconds"), "source": source,
                               "kind": kind, "hour": f"{a.day} {hh}", "mb": round(n / 1e6, 3),
                               "seconds": round(time.perf_counter() - t0, 4)}
                        w.writerow(row)
                        rows.append(row)
            print(f"{a.day} {hh} read", flush=True)
    for kind in ("raw_whole", "parquet_cols", "parquet_market"):
        medians = {s: statistics.median(r["seconds"] for r in rows if r["kind"] == kind and r["source"] == s)
                   for s in ("disk", "bucket")}
        print(f"{kind}: " + ", ".join(f"{s} median {m:.3f} s" for s, m in medians.items()))
    print(f"rows in {path}")


if __name__ == "__main__":
    main()
