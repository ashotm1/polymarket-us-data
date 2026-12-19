"""Download the exchange's daily public reports into data/raw: the Time & Sales tape and the Daily
Market Report.

    .venv/Scripts/python.exe fetch/fetch_exchange_reports.py --plan     # what is missing, no download
    .venv/Scripts/python.exe fetch/fetch_exchange_reports.py            # both reports, all missing days
    .venv/Scripts/python.exe fetch/fetch_exchange_reports.py --report tape --since 20261017
    .venv/Scripts/python.exe fetch/fetch_exchange_reports.py --limit 2  # quick test

Both are static files on polymarketexchange.com (CloudFront, not the API gateway, so they do not
count against the API's per-IP rate limit), one CSV per business day, listed with size,
lastModified and eTag in a manifest.json beside them. No key. The docs pages are faqs/execution-tape
and faqs/eod-reporting.

  tape  /files/time-and-sales/YYYYMMDD-time-and-sales.csv. Every fill on the exchange, one row per
        maker fill (a taker order that hits several makers is several rows with the same time):
        Transaction Time (nanoseconds, ET offset), Symbol, Last Price (YES price, like the
        websocket), Last Quantity. No side or aggressor. From 2025-10-29, ~22 GB.
  dmr   /files/daily-market-report/YYYYMMDD-daily-market-report.csv. One row per market per
        business day: open interest, volume by type, low/high bid, offer and trade, settlement
        price. From 2025-10-28, ~5 GB.

A business day runs from 17:00 ET the day before. Why the tape matters: the websocket TRADE stream
leaves out fills between two orders that carry no intent (institutional API orders), about a third
of match-winner volume (measured 2026-10-26). The tape has every fill, but only from the next day.

Output, raw and append-only:
  data/raw/<report>/<YYYY-MM>/<YYYYMMDD>-<name>-<eTag first 8>.csv.gz   the file as served, gzipped
  data/raw/<report>/index.csv                                         one row per saved version
  data/raw/<report>/manifests/<UTC time>.json                         each manifest as fetched

The exchange sometimes replaces a day's file (the manifest's wasModified) and each version has its
own eTag, so a replaced day is saved again as a new file beside the old one, with the eTag in the
name, and nothing is overwritten. A day counts as done when the version with the manifest's
current eTag is saved; index.csv says which version is newest.

Checks: the eTag is the MD5 of the file (checked on two files 2026-10-26; no eTag carries the "-"
of a multipart upload), so every download must match both the manifest's size and its MD5. A file
is written under a temp name and renamed only after both pass, so a crash or a cut connection never
leaves a file that looks done. Re-run to resume; failures are listed and the exit code is 1. Stops
if free disk space falls under 5 GB.

Newest days first. Two downloads at a time by default: the recorders and any trading program share this
connection, so do not saturate it while they run (--workers to change).
"""
import argparse
import csv
import gzip
import hashlib
import json
import os
import shutil
import sys
import threading
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone

from paths import data

SITE = "https://www.polymarketexchange.com/files/"
REPORTS = {"tape": ("time-and-sales", "time_and_sales"),            # name on the site, folder in raw/
           "dmr": ("daily-market-report", "daily_market_report")}
HEADERS = {"User-Agent": "polymarket-us-data"}
TIMEOUT = 30            # seconds without data before a read gives up
CHUNK = 1 << 20
TRIES = 3
MIN_FREE = 5 * 1024 ** 3
INDEX_COLS = ["day", "file", "etag", "size", "last_modified", "fetched_at"]

t0 = time.time()
lock = threading.Lock()


def say(msg):
    with lock:
        print(f"[{fmt_dur(time.time() - t0):>7}] {msg}", flush=True)


def fmt_dur(s):
    s = int(s)
    return f"{s // 3600}h{s % 3600 // 60:02d}m" if s >= 3600 else f"{s // 60}m{s % 60:02d}s"


def gb(n):
    return f"{n / 1e9:.2f} GB"


def manifest(report):
    """The report's file list, newest day first; each manifest is also saved as fetched."""
    name, folder = REPORTS[report]
    with urllib.request.urlopen(urllib.request.Request(f"{SITE}{name}/manifest.json", headers=HEADERS),
                                timeout=TIMEOUT) as r:
        raw = r.read()
    out = data(os.path.join("raw", folder, "manifests"))
    os.makedirs(out, exist_ok=True)
    with open(os.path.join(out, datetime.now(timezone.utc).strftime("%Y-%m-%dT%H%M%SZ") + ".json"), "wb") as f:
        f.write(raw)
    files = [e for e in json.loads(raw)["files"] if e["filename"][:8].isdigit()]
    return sorted(files, key=lambda e: e["filename"], reverse=True)


def index_path(report):
    return data(os.path.join("raw", REPORTS[report][1], "index.csv"))


def saved(report):
    """(day, eTag) of every version already saved."""
    path = index_path(report)
    if not os.path.exists(path):
        return set()
    with open(path, newline="", encoding="utf-8") as f:
        return {(r["day"], r["etag"]) for r in csv.DictReader(f)}


def record(report, row):
    path = index_path(report)
    with lock:
        new = not os.path.exists(path)
        with open(path, "a", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=INDEX_COLS)
            if new:
                w.writeheader()
            w.writerow(row)


class Progress:
    def __init__(self, files, size):
        self.files, self.size, self.done_files, self.done = files, size, 0, 0

    def add(self, n):
        with lock:
            self.done += n

    def line(self):
        rate = self.done / max(time.time() - t0, 1e-9)
        eta = (self.size - self.done) / rate if rate else 0
        return (f"{self.done_files}/{self.files} files, {gb(self.done)} of {gb(self.size)}, "
                f"{rate / 1e6:.1f} MB/s, about {fmt_dur(eta)} left")


def fetch(report, e, prog):
    """Download one file; returns None when saved, else the reason it failed."""
    name, folder = REPORTS[report]
    day, etag = e["filename"][:8], e["eTag"]
    out = data(os.path.join("raw", folder, f"{day[:4]}-{day[4:6]}"))
    os.makedirs(out, exist_ok=True)
    path = os.path.join(out, f"{day}-{name}-{etag[:8]}.csv.gz")
    tmp = path + ".tmp"
    why = "not tried"
    for attempt in range(TRIES):
        if shutil.disk_usage(out).free < MIN_FREE:
            return "less than 5 GB of disk left"
        n, md5 = 0, hashlib.md5()
        try:
            req = urllib.request.Request(f"{SITE}{name}/{e['filename']}?v={etag}", headers=HEADERS)
            with urllib.request.urlopen(req, timeout=TIMEOUT) as r, gzip.open(tmp, "wb", compresslevel=6) as g:
                while chunk := r.read(CHUNK):
                    md5.update(chunk)
                    g.write(chunk)
                    n += len(chunk)
                    prog.add(len(chunk))
            if n != e["size"]:
                why = f"got {n:,} bytes, manifest says {e['size']:,}"
            elif md5.hexdigest() != etag:
                why = "MD5 does not match the eTag"
            else:
                os.replace(tmp, path)
                rel = os.path.relpath(path, data(os.path.join("raw", folder))).replace(os.sep, "/")
                record(report, {"day": day, "file": rel,
                                "etag": etag, "size": n, "last_modified": e["lastModified"],
                                "fetched_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")})
                return None
        except Exception as ex:
            why = f"{type(ex).__name__}: {ex}"
        prog.add(-n)
        if os.path.exists(tmp):
            os.remove(tmp)
        time.sleep(5 * (attempt + 1))
    return why


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--report", choices=["tape", "dmr", "both"], default="both")
    ap.add_argument("--since", help="first day, YYYYMMDD")
    ap.add_argument("--until", help="last day, YYYYMMDD")
    ap.add_argument("--limit", type=int, help="at most this many files per report")
    ap.add_argument("--workers", type=int, default=2)
    ap.add_argument("--plan", action="store_true", help="print what is missing and stop")
    a = ap.parse_args()

    jobs = []
    for report in (["tape", "dmr"] if a.report == "both" else [a.report]):
        files = manifest(report)
        have = saved(report)
        days = {d for d, _ in have}
        todo = [e for e in files
                if (e["filename"][:8], e["eTag"]) not in have
                and (not a.since or e["filename"][:8] >= a.since)
                and (not a.until or e["filename"][:8] <= a.until)][:a.limit]
        replaced = sum(e["filename"][:8] in days for e in todo)
        say(f"{report}: {len(files)} days listed ({files[-1]['filename'][:8]} to {files[0]['filename'][:8]}, "
            f"{gb(sum(e['size'] for e in files))}); on disk {len(have)} versions; to fetch {len(todo)} files, "
            f"{gb(sum(e['size'] for e in todo))}" + (f", {replaced} of them replaced days" if replaced else ""))
        jobs += [(report, e) for e in todo]
    if a.plan or not jobs:
        return 0

    prog = Progress(len(jobs), sum(e["size"] for _, e in jobs))
    failed, stop = [], threading.Event()

    def status():
        while not stop.wait(15):
            say(prog.line())

    threading.Thread(target=status, daemon=True).start()
    with ThreadPoolExecutor(a.workers) as pool:
        futures = {pool.submit(fetch, r, e, prog): (r, e["filename"]) for r, e in jobs}
        for fut in as_completed(futures):
            r, fn = futures[fut]
            why = fut.result()
            with lock:
                prog.done_files += 1
            if why:
                failed.append(f"{r} {fn}: {why}")
                say(f"FAILED {r} {fn}: {why}")
    stop.set()
    say(f"DONE: {prog.line().split(', about')[0]}; failed: {len(failed) or 'none'}")
    for f in failed:
        print("  " + f)
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
