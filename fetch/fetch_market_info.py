"""Download each finished tennis, table tennis and esports match winner's market once, within a day of its
close, to keep the values the API rewrites later (the fee coefficient above all: the API shows a market's
value on the day it is read, so a later download cannot recover it).

    .venv/Scripts/python.exe fetch/fetch_market_info.py           # markets of the last 3 days not yet held
    .venv/Scripts/python.exe fetch/fetch_market_info.py --days 7

Which markets: the score feed (data/raw/scores, recorder/scores.py) names every live event; a match winner's
slug is aec- + the event's slug. An event counts once its last line is over an hour old. A market saved
before it resolved is asked again on the next run, until it has resolved.

GET /v1/market/slug/<slug> (public, no key) on the API gateway, so it shares the per-IP rate limit with any other API client:
RPS requests a second at most, 5 s timeout, 3 tries. derive/daily.py skips it while a program named by --api-user runs.

Output, raw and append-only:
  data/raw/market_info/<UTC date>.jsonl.gz   one line per answer: {"recv": unix s, "slug": ..., "market": {...}}
  data/raw/market_info/index.csv             slug, recv, status of every answer (what is held)
derive/market_info.py builds the table from these.
"""
import argparse
import csv
import glob
import gzip
import json
import os
import sys
import threading
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor

from paths import data

GATEWAY = "https://gateway.polymarket.us"
HEADERS = {"User-Agent": "polymarket-us-data"}
SPORTS = ("tennis", "table-tennis", "esports")
OUT = data(os.path.join("raw", "market_info"))
INDEX = os.path.join(OUT, "index.csv")
RPS = 4.0
SETTLE = 3600       # s after an event's last line before its market is asked
_lock = threading.Lock()
_next = [0.0]


def log(msg):
    print(f"[{time.strftime('%H:%M:%S')}] {msg}", flush=True)


def finished_events(days):
    """{event slug: time of its last line} for the in-scope events seen in the last `days` days."""
    last = {}
    since = time.strftime("%Y-%m-%d", time.gmtime(time.time() - days * 86400))
    for path in sorted(glob.glob(os.path.join(data(os.path.join("raw", "scores")), "2026-*", "*.jsonl.gz"))):
        if path.split(os.sep)[-2] < since:
            continue
        try:
            for line in gzip.open(path, "rt"):
                if not any(f'"{s}"' in line for s in SPORTS):
                    continue
                try:
                    d = json.loads(line)
                except ValueError:
                    continue
                if d.get("sport") not in SPORTS:
                    continue
                s = (d.get("event") or {}) if d.get("kind") == "new" else d
                if s.get("slug"):
                    last[s["slug"]] = max(last.get(s["slug"], 0.0), d["recv"])
        except (EOFError, OSError):
            continue
    now = time.time()
    return {k: v for k, v in last.items() if now - v > SETTLE}


def held():
    """Slugs already saved once resolved (asked again otherwise)."""
    done = set()
    if os.path.exists(INDEX):
        with open(INDEX, newline="") as f:
            for r in csv.DictReader(f):
                if r["status"] == "MARKET_STATUS_RESOLVED":
                    done.add(r["slug"])
    return done


def get(slug):
    for attempt in range(3):
        with _lock:                                   # one request per 1/RPS s across threads
            wait = _next[0] - time.time()
            _next[0] = max(_next[0], time.time()) + 1 / RPS
        if wait > 0:
            time.sleep(wait)
        try:
            req = urllib.request.Request(f"{GATEWAY}/v1/market/slug/{slug}", headers=HEADERS)
            with urllib.request.urlopen(req, timeout=5) as r:
                return json.loads(r.read())["market"]
        except urllib.error.HTTPError as e:
            if e.code == 404:
                return None
            time.sleep(2 + 4 * attempt * (e.code == 429))
        except Exception:
            time.sleep(1 + 2 * attempt)
    raise RuntimeError(f"no answer for {slug}")


def main():
    ap = argparse.ArgumentParser(description=(__doc__ or "").split("\n")[0])
    ap.add_argument("--days", type=int, default=3, help="score-feed days to look back")
    a = ap.parse_args()
    os.makedirs(OUT, exist_ok=True)
    ev = finished_events(a.days)
    have = held()
    todo = sorted(s for s in ("aec-" + k for k in ev) if s not in have)
    log(f"{len(ev):,} finished events in the last {a.days} days; {len(todo):,} markets to ask")
    out = gzip.open(os.path.join(OUT, time.strftime("%Y-%m-%d", time.gmtime()) + ".jsonl.gz"), "at")
    new_index = not os.path.exists(INDEX)
    idx = open(INDEX, "a", newline="")
    w = csv.writer(idx)
    if new_index:
        w.writerow(["slug", "recv", "status"])
    got, missing, failed = 0, 0, 0
    with ThreadPoolExecutor(4) as pool:
        futures = [(s, pool.submit(get, s)) for s in todo]
        for n, (slug, fut) in enumerate(futures, 1):
            try:
                m = fut.result()
            except RuntimeError:
                failed += 1
                continue
            if m is None:
                missing += 1
                continue
            recv = time.time()
            out.write(json.dumps({"recv": recv, "slug": slug, "market": m}) + "\n")
            w.writerow([slug, f"{recv:.0f}", m.get("status", "")])
            got += 1
            if n % 200 == 0:
                log(f"  {n:,}/{len(todo):,}")
    out.close()
    idx.close()
    log(f"done: {got:,} saved, {missing:,} with no market, {failed:,} failed")
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
