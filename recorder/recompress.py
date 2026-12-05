#!/usr/bin/env python3
"""Recompress the websocket recorder's gzip hour files as zstd, byte for byte (the switch of 2026-12-05).

    .venv/Scripts/python.exe -m recorder.recompress --dry-run   count what would be done
    .venv/Scripts/python.exe -m recorder.recompress             do it (3 workers), resumable

Each data/raw/ws/**/<hour>.jsonl.gz (both layouts) becomes <hour>.jsonl.zst in the same folder: one zstd frame
with storage.LONG, the recorder's own settings. A file is converted only if every gzip member decompresses
whole (storage.gzip_members, the Parquet builder's reader): a file cut off mid-write or with a member that does
not decompress is kept as gzip and listed, so nothing is ever rewritten from a partial read. Before the gzip is
deleted, the new file is decompressed again and must give the same bytes (SHA-256 and length) and end exactly at
its frame end. The zstd file keeps the gzip's modification time, so the Parquet builder does not see the hour
as changed (it rebuilds hours whose raw files are newer than their Parquet). Files changed in the last
FRESH seconds are left for a later run (a recorder may still be writing them).

The new recorder never takes a gzip hour's name: a new writer starts <hour>.1.jsonl.zst when <hour>.jsonl.gz
exists (storage.next_part), so <hour>.jsonl.zst is free for the conversion and the parts stay in time order.
If <hour>.jsonl.zst already exists (a run stopped between writing it and deleting the gzip), it must hold the
same bytes, and only then is the gzip deleted.

One line per file goes to data/raw/ws/recompress.csv: paths, sizes, the content's SHA-256 and length, and what
happened. Memory per worker: one gzip member (up to ~100 MB) and the compressor (~160 MB). Measured on 10 hour
files (2026-12-05, 1.31 GB of gzip): 8.7x smaller, ~160 s of work per GB of gzip.
"""
import argparse
import csv
import glob
import hashlib
import os
import time
from multiprocessing import Pool
from typing import Union

from compression import zstd

from runtime import ROOT

from .storage import LONG, gzip_members, zstd_pieces

RAW = os.path.join(ROOT, "data", "raw", "ws")
MANIFEST = os.path.join(RAW, "recompress.csv")
FIELDS = ["gz", "zst", "gz_bytes", "zst_bytes", "content_bytes", "sha256", "status", "seconds"]
FRESH = 600
WORKERS = 3
Row = dict[str, Union[str, int, float]]


def gz_files(raw: str | None = None) -> list[str]:
    raw = raw or RAW
    return sorted(glob.glob(os.path.join(raw, "*", "*.jsonl.gz")) + glob.glob(os.path.join(raw, "*", "*", "*.jsonl.gz")))


def digest(path: str) -> tuple[str, int, str]:
    """(SHA-256, length, how it ended) of a zstd file's content."""
    h, n, end = hashlib.sha256(), 0, ""
    for data, end in zstd_pieces(path):
        h.update(data)
        n += len(data)
    return h.hexdigest(), n, end


def convert(gz: str) -> Row:
    """Convert one gzip file; returns its manifest row."""
    t0 = time.time()
    st = os.stat(gz)
    zst = gz[:-len(".gz")] + ".zst"
    row: Row = {"gz": gz, "zst": "", "gz_bytes": st.st_size, "zst_bytes": "", "content_bytes": "", "sha256": ""}

    def done(status: str) -> Row:
        return {**row, "status": status, "seconds": round(time.time() - t0, 1)}

    h, n, comp, tmp = hashlib.sha256(), 0, zstd.ZstdCompressor(options=LONG), zst + ".tmp"
    end = "ok"
    with open(tmp, "wb") as f:
        for data, end in gzip_members(gz):
            if end != "ok":
                break
            h.update(data)
            n += len(data)
            f.write(comp.compress(data))
        else:
            end = "ok"
        f.write(comp.flush())
    row.update(content_bytes=n, sha256=h.hexdigest())
    if end != "ok":
        os.remove(tmp)
        return done(f"kept: gzip {end}")
    if digest(tmp) != (h.hexdigest(), n, "ok"):
        os.remove(tmp)
        return done("kept: the zstd copy did not read back the same")
    if os.path.exists(zst):
        os.remove(tmp)
        if digest(zst) != (h.hexdigest(), n, "ok"):
            return done("kept: a different file already has the zstd name")
        status = "converted earlier; gzip deleted now"
    else:
        os.replace(tmp, zst)
        status = "converted"
    os.utime(zst, ns=(st.st_atime_ns, st.st_mtime_ns))
    os.remove(gz)
    row.update(zst=zst, zst_bytes=os.path.getsize(zst))
    return done(status)


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--dry-run", action="store_true", help="only count what would be converted")
    args = ap.parse_args()
    now = time.time()
    todo = [f for f in gz_files() if now - os.path.getmtime(f) > FRESH]
    todo.sort(key=os.path.getsize, reverse=True)       # the biggest first, so the end is not one long file
    total = sum(os.path.getsize(f) for f in todo)
    print(f"{len(todo)} gzip files, {total / 1e9:.1f} GB to convert ({len(gz_files()) - len(todo)} left: changed in "
          f"the last {FRESH} s)", flush=True)
    if args.dry_run or not todo:
        return
    new = not os.path.exists(MANIFEST)
    t0 = last = time.time()
    done_gz = done_zst = 0
    counts: dict[str, int] = {}
    with open(MANIFEST, "a", newline="", encoding="utf-8") as m, Pool(WORKERS, maxtasksperchild=20) as pool:
        w = csv.DictWriter(m, FIELDS)
        if new:
            w.writeheader()
        for i, r in enumerate(pool.imap_unordered(convert, todo), 1):
            w.writerow(r)
            m.flush()
            status = str(r["status"])
            counts[status] = counts.get(status, 0) + 1
            done_gz += int(r["gz_bytes"])
            done_zst += int(r["zst_bytes"] or 0)
            if not status.startswith("conv"):
                print(f"KEPT {r['gz']}: {r['status']}", flush=True)
            if time.time() - last > 180 or i == len(todo):
                last = time.time()
                rate = done_gz / (last - t0)
                print(f"{i}/{len(todo)} files, {done_gz / 1e9:.1f} of {total / 1e9:.1f} GB gzip -> "
                      f"{done_zst / 1e9:.1f} GB zstd, {(last - t0) / 60:.0f} min, "
                      f"~{(total - done_gz) / rate / 60:.0f} min left; {counts}", flush=True)
    print(f"done in {(time.time() - t0) / 60:.0f} min: {counts}", flush=True)


if __name__ == "__main__":
    main()
