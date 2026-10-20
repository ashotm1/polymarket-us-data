"""Download the list of closed sports markets into a dated snapshot under data/raw/markets.

    .venv/Scripts/python.exe fetch/fetch_markets.py

Pages of GET /v1/markets?closed=true&categories=sports&limit=500&offset=N, saved exactly as the
API returns them:

  data/raw/markets/<YYYY-MM-DD>/closed_sports_<offset 7 digits>.json.gz
  data/raw/markets/<YYYY-MM-DD>/summary.json

Why a folder per run: a page is named by its offset, and every new closed market shifts which
markets land on which offset, so a second download into one folder would rewrite pages that
raw/ promises never to change. Each run therefore gets its own folder (UTC date), and
build_markets_table.py merges all of them, the newest copy of a market winning. The first
download (2026-10-17) sits directly in data/raw/markets/ and counts as the oldest snapshot.

Quirks of the list (seen 2026-10-16): at most 500 per page; orderBy is ignored; a transient
empty page can appear mid-list, so the run stops only when a whole batch of pages is empty.

Re-running on the same day resumes: pages already in today's folder are kept and not fetched
again. A page is written to a temporary name and renamed, so a crash never leaves a
half-written page. Pages that still fail after retries are listed and the exit code is 1, so a
re-run fills them in.
"""
import collections
import gzip
import json
import os
import sys
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

from paths import data

GATEWAY = "https://gateway.polymarket.us"
LIST = GATEWAY + "/v1/markets?closed=true&categories=sports&limit=500&offset="
HEADERS = {"User-Agent": "kelly-table-share"}
PAGE = 500
BATCH = 8            # pages fetched at once, one thread each
TIMEOUT = 15         # seconds; a full page is a few hundred KB
WAIT_FOR_GATEWAY = 120


def reachable():
    try:
        urllib.request.urlopen(urllib.request.Request(GATEWAY + "/v1/sports", headers=HEADERS), timeout=5)
        return True
    except Exception:
        return False


def fetch_page(folder, off):
    """Markets on the page at this offset, or None if it kept failing. Saved pages are reused."""
    path = os.path.join(folder, f"closed_sports_{off:07d}.json.gz")
    if os.path.exists(path):
        with gzip.open(path) as f:
            return json.loads(f.read().decode("utf-8")).get("markets", [])
    for attempt in range(4):
        try:
            with urllib.request.urlopen(urllib.request.Request(LIST + str(off), headers=HEADERS),
                                        timeout=TIMEOUT) as r:
                raw = r.read()
            markets = json.loads(raw.decode("utf-8")).get("markets", [])
            tmp = path + ".tmp"
            with gzip.open(tmp, "wb") as f:
                f.write(raw)
            os.replace(tmp, path)
            return markets
        except Exception:
            time.sleep(2 + 3 * attempt)
    return None


def main():
    folder = data(os.path.join("raw", "markets", datetime.now(timezone.utc).strftime("%Y-%m-%d")))
    os.makedirs(folder, exist_ok=True)
    t0 = time.time()
    print(f"checking the gateway, then downloading into {folder}", flush=True)
    while not reachable():
        if time.time() - t0 > WAIT_FOR_GATEWAY:
            print("FAILED: gateway unreachable for 2 minutes", flush=True)
            return 1
        time.sleep(10)

    slugs, prefixes, failed = set(), collections.Counter(), []
    off, last_print = 0, 0.0
    with ThreadPoolExecutor(BATCH) as pool:
        while True:
            offsets = range(off, off + BATCH * PAGE, PAGE)
            pages = list(pool.map(lambda o: fetch_page(folder, o), offsets))
            for o, markets in zip(offsets, pages):
                if markets is None:
                    failed.append(o)
                    continue
                for m in markets:
                    if m["slug"] not in slugs:
                        slugs.add(m["slug"])
                        prefixes["-".join(m["slug"].split("-")[:2])] += 1
            off += BATCH * PAGE
            if time.time() - last_print >= 10:
                print(f"[{time.time() - t0:4.0f}s] offset {off:,}: {len(slugs):,} markets, "
                      f"{len(failed)} pages failed", flush=True)
                last_print = time.time()
            if all(m == [] for m in pages) or off > 5_000_000:
                break

    with open(os.path.join(folder, "summary.json"), "w", encoding="utf-8") as f:
        json.dump({"markets": len(slugs), "last_offset": off, "failed_pages": failed,
                   "prefixes": dict(prefixes.most_common())}, f, indent=1)
    print(f"DONE: {len(slugs):,} markets, failed pages: {failed or 'none'}, {time.time() - t0:.0f}s", flush=True)
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
