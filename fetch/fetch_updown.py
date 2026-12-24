"""Download the Bitcoin up/down markets once they are settled, and the index price they settle on, second by second.

    .venv/Scripts/python.exe fetch/fetch_updown.py                      # the last 3 days, what is not held yet
    .venv/Scripts/python.exe fetch/fetch_updown.py --since 2026-09-23    # everything since the markets began

Which markets: the windows of polymarket/updown.py, worked out from the clock. A window is asked for once it has been
over for SETTLE s, and again on the next run until its market is resolved.

- GET /v1/markets?slug=...&slug=...  up to BATCH markets in one request, as the API returns them: `assetPriceTerms`
  holds the target (`priceToBeat`) and the final price (`settlementPrice`). A window that never existed is left out of
  the answer, without an error.
- GET /v1/asset-prices/history  the index (BRTI), one candle a second. An answer holds at most 3,600 candles and is cut
  there without a word, so a day is 24 requests, and a day is saved only once it is over. The history starts on
  2026-09-01.
Both are public, no key. They share the per-IP rate limit with every other API client: RPS requests a second at most,
5 s timeout, 4 tries.

Output, raw and append-only:
  data/updown/raw/markets/<UTC date of the download>.jsonl.gz   {"recv": unix s, "slug": ..., "market": {...}} per line
  data/updown/raw/markets/index.csv                            slug, recv, status of every answer (what is held)
  data/updown/raw/prices/<asset>/<UTC day>.jsonl.gz            the day's 24 answers, one per line
derive/updown.py builds the tables from these.
"""
import argparse
import csv
import gzip
import json
import os
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone

from paths import ROOT, data

sys.path.insert(0, ROOT)
from polymarket import updown  # noqa: E402

GATEWAY = "https://gateway.polymarket.us"
HEADERS = {"User-Agent": "polymarket-us-data"}
MARKETS = data(os.path.join("updown", "raw", "markets"))
PRICES = data(os.path.join("updown", "raw", "prices"))
INDEX = os.path.join(MARKETS, "index.csv")
FIRST_5M = datetime(2026, 10, 22, tzinfo=timezone.utc).timestamp()     # no 5m market before this day
SETTLE = 900          # s after a window's end before its market is asked for
BATCH = 100           # markets in one request
HOUR = 3600           # s, and the most candles in one answer
RPS = 4.0
_lock = threading.Lock()
_next = [0.0]


def log(msg):
    print(f"[{time.strftime('%H:%M:%S')}] {msg}", flush=True)


def get(path, params, rps):
    """The answer's JSON, at most rps requests a second across threads."""
    url = f"{GATEWAY}{path}?{urllib.parse.urlencode(params)}"
    for attempt in range(4):
        with _lock:
            wait = _next[0] - time.time()
            _next[0] = max(_next[0], time.time()) + 1 / rps
        if wait > 0:
            time.sleep(wait)
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers=HEADERS), timeout=5) as r:
                return json.loads(r.read())
        except urllib.error.HTTPError as e:
            time.sleep(2 + 4 * attempt * (e.code == 429))
        except Exception:
            time.sleep(1 + 2 * attempt)
    raise RuntimeError(f"no answer: {url[:120]}")


def held():
    """Slugs already saved once resolved."""
    if not os.path.exists(INDEX):
        return set()
    with open(INDEX, newline="") as f:
        return {r["slug"] for r in csv.DictReader(f) if r["status"] == "MARKET_STATUS_RESOLVED"}


def wanted(since, now, have):
    """The finished windows from `since` on that are not held, oldest first."""
    return [w.slug for w in updown.between(since, now) if w.end + SETTLE < now and w.slug not in have
            and (w.horizon != "5m" or w.start >= FIRST_5M)]


def fetch_markets(since, rps):
    """Save the markets not held yet; returns the number of requests that failed."""
    todo = wanted(since, time.time(), held())
    log(f"markets: {len(todo):,} windows to ask for")
    if not todo:
        return 0
    os.makedirs(MARKETS, exist_ok=True)
    batches = [todo[i:i + BATCH] for i in range(0, len(todo), BATCH)]
    new_index = not os.path.exists(INDEX)
    got = resolved = failed = 0
    with ThreadPoolExecutor(4) as pool, open(INDEX, "a", newline="") as idx:
        w = csv.writer(idx)
        if new_index:
            w.writerow(["slug", "recv", "status"])
        jobs = [pool.submit(get, "/v1/markets", [("slug", s) for s in b] + [("limit", BATCH)], rps) for b in batches]
        for n, (batch, job) in enumerate(zip(batches, jobs), 1):
            try:
                ms = [m for m in job.result()["markets"] if m["slug"] in set(batch)]
            except RuntimeError as e:
                failed += 1
                log(f"  {e}")
                continue
            recv = time.time()
            path = os.path.join(MARKETS, time.strftime("%Y-%m-%d", time.gmtime(recv)) + ".jsonl.gz")
            with gzip.open(path, "at", encoding="utf-8") as out:       # a member a batch: a crash loses one batch
                out.writelines(json.dumps({"recv": recv, "slug": m["slug"], "market": m}) + "\n" for m in ms)
            w.writerows([m["slug"], f"{recv:.0f}", m.get("status", "")] for m in ms)
            idx.flush()
            got += len(ms)
            resolved += sum(m.get("status") == "MARKET_STATUS_RESOLVED" for m in ms)
            if n % 50 == 0:
                log(f"  {n}/{len(batches)} requests, {got:,} markets")
    log(f"markets: {got:,} saved ({resolved:,} resolved), {len(todo) - got:,} not answered, {failed} requests failed")
    return failed


def fetch_day(asset, day, rps, pool):
    """Save one UTC day of the index's seconds; returns how many seconds it holds."""
    t0 = datetime.strptime(day, "%Y-%m-%d").replace(tzinfo=timezone.utc).timestamp()
    jobs = [pool.submit(get, "/v1/asset-prices/history", [
        ("assets", f"{updown.CATEGORY}:{asset}"), ("from", int(t0) + h * HOUR), ("to", int(t0) + (h + 1) * HOUR - 1),
        ("bucket", "ASSET_PRICE_BUCKET_1S")], rps) for h in range(24)]
    answers = [j.result() for j in jobs]
    seconds = {c["timestamp"] for a in answers for s in a.get("series") or [] for c in s["candles"]}
    folder = os.path.join(PRICES, asset)
    os.makedirs(folder, exist_ok=True)
    path = os.path.join(folder, f"{day}.jsonl.gz")
    with gzip.open(path + ".tmp", "wt", encoding="utf-8") as f:
        f.writelines(json.dumps(a, separators=(",", ":")) + "\n" for a in answers)
    os.replace(path + ".tmp", path)
    return len(seconds)


def fetch_prices(since, rps):
    """Save the finished UTC days not on disk yet; returns the number of days that failed."""
    today = datetime.now(timezone.utc).date()
    first = datetime.fromtimestamp(since, timezone.utc).date()
    days = [f"{first + timedelta(days=i)}" for i in range((today - first).days)]
    failed = 0
    with ThreadPoolExecutor(4) as pool:
        for asset in updown.ASSETS:
            todo = [d for d in days if not os.path.exists(os.path.join(PRICES, asset, f"{d}.jsonl.gz"))]
            log(f"{asset} index: {len(todo)} days to fetch")
            for n, day in enumerate(todo, 1):
                try:
                    seconds = fetch_day(asset, day, rps, pool)
                except RuntimeError as e:
                    failed += 1
                    log(f"  {day}: {e}")
                    continue
                if seconds < 86400:
                    log(f"  {day}: {86400 - seconds:,} seconds missing in the exchange's answer")
                if n % 10 == 0:
                    log(f"  {n}/{len(todo)} days")
    return failed


def main():
    ap = argparse.ArgumentParser(description=(__doc__ or "").split("\n")[0])
    ap.add_argument("--since", help="UTC date to start from (default: 3 days ago)")
    ap.add_argument("--rps", type=float, default=RPS, help="requests a second at most")
    a = ap.parse_args()
    since = datetime.strptime(a.since, "%Y-%m-%d").replace(tzinfo=timezone.utc).timestamp() if a.since \
        else time.time() - 3 * 86400
    failed = fetch_markets(since, a.rps) + fetch_prices(since, a.rps)
    log("done" if not failed else f"done, {failed} failed: run it again to fill them in")
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
