"""Fetch 1-minute price history for match-winner markets into data/raw/price_history.

Which markets: match winners in data/derived/markets.csv for tennis, table
tennis, esports and efootball (the app's eSoccer), esports limited to cs2 and
valorant (build that table first with python -m derive.markets). A match winner
is the aec- market, except in efootball, where a match is 3-way and has three
atc- markets (each team, and the draw), all fetched. Tennis first, newest first
within each sport.

Other sports (soccer, baseball, basketball, football, hockey, darts, cricket,
pickleball, ufc, boxing, other; added 2026-10-23) take their full-game winners
by sportsMarketType (FULL_GAME), never period, half, quarter, inning or
regulation winners. --sport takes one or more sports.

Window: one call per market, covering its whole life, from an hour before it
was listed to five minutes after it closed. The docs say custom ranges are
"intended for" up to 24 hours, but that is not enforced: one call returned
15.7 days at one point per minute with no gaps (tested 2026-10-17). Points
start at the listing, so asking from before it costs nothing, and the whole
life also catches matches that were postponed or suspended past the scheduled
day. Markets that closed before their scheduled start (cancelled, walkovers,
moved starts) are skipped and counted.

Output, raw and append-only like the market list:
  data/raw/price_history/<sport>/<YYYY-MM>/<slug>.json.gz   exact API response
  data/raw/price_history/index.csv                         one row per market

Built to run unattended for hours:
  - Resumable: a market is done once its latest index row has a final status
    (ok, empty, http400, http404, badformat) and its window reached the close.
    Re-run to continue. Markets fetched before 2026-10-17 used a window
    capped at 24 hours; the ones that were cut short get fetched again.
  - Files are written to a temp name and renamed, so a crash never leaves a
    half-written file that looks done.
  - Rate: starts at --rps, halves on HTTP 429 or 403, creeps back up after a
    run of successes, never above the documented 20 req/s per IP.
  - Network down: one thread probes the gateway every 15 s while the rest wait.
    Gives up after 2 hours down.
  - Sanity checks on every response (prices in 0..1, timestamps inside the
    window); odd ones are counted and the first few printed as WARN.
  - Stops cleanly if free disk space falls under 2 GB.

Output lines: a status line every --every seconds, and PAUSED, RESUMED, RATE,
WARN, FAILED and DONE lines the moment they happen.

    python fetch_price_history.py                   # everything
    python fetch_price_history.py --limit 40        # quick test
    python fetch_price_history.py --sport tennis
"""
import argparse
import collections
import csv
import datetime as dt
import gzip
import json
import os
import shutil
import sys
import threading
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor

from paths import data

GATEWAY = "https://gateway.polymarket.us"
URL = (GATEWAY + "/v1/price-history?symbol={slug}"
       "&timestamp.startTimestamp={a}&timestamp.endTimestamp={b}&fidelity=1")
OUT = data(os.path.join("raw", "price_history"))
INDEX = os.path.join(OUT, "index.csv")
MARKETS = data(os.path.join("derived", "markets.csv"))
ESPORTS_LEAGUES = {"cs2", "valorant"}
MATCH_WINNER = {"efootball": "atc"}      # bet type of a sport's match winner markets; aec otherwise
# Sports picked by market type instead: their full-game (match) winners only
FULL_GAME = {
    "soccer": {"soccer_team_full_time_winner"},
    "baseball": {"baseball_team_full_game_winner", "moneyline"},
    "basketball": {"basketball_team_full_game_winner", "moneyline"},
    "football": {"football_team_full_game_winner", "moneyline"},
    "hockey": {"hockey_team_full_game_winner", "moneyline"},
    "darts": {"darts_match_winner"},
    "cricket": {"cricket_match_winner"},
    "pickleball": {"pickleball_match_winner", "moneyline"},
    "ufc": {"ufc_fight_winner", "moneyline"},
    "boxing": {"boxing_match_winner", "moneyline"},
    "other": {"moneyline", "rugby_match_winner", "beach_volleyball_match_winner"},
}
SPORTS = ["tennis", "table tennis", "esports", "efootball", *FULL_GAME]
BEFORE = 3600          # margin before the listing
AFTER = 300            # margin after the close
MAX_RPS = 18.0         # documented public limit is 20 req/s per IP
FINAL = {"ok", "empty", "http400", "http404", "badformat"}
INDEX_COLS = ["slug", "sport", "status", "points", "first_ts", "last_ts", "start_ts",
              "end_ts", "fetched_at"]
HEADERS = {"User-Agent": "polymarket-us-data"}

t0 = time.time()
print_lock = threading.Lock()


def say(msg):
    with print_lock:
        print(f"[{fmt_dur(time.time() - t0):>7}] {msg}", flush=True)


def fmt_dur(s):
    s = int(s)
    return f"{s // 3600}h{s % 3600 // 60:02d}m" if s >= 3600 else f"{s // 60}m{s % 60:02d}s"


def ts(iso):
    return int(dt.datetime.fromisoformat(iso.replace("Z", "+00:00")).timestamp())


class Rate:
    """Shared request pacing that backs off on rate limits and recovers slowly."""

    def __init__(self, rps):
        self.rps, self.lock, self.next, self.streak = rps, threading.Lock(), time.time(), 0

    def wait(self):
        with self.lock:
            now = time.time()
            slot = max(now, self.next)
            self.next = slot + 1 / self.rps
        time.sleep(max(0.0, slot - now))

    def ok(self):
        with self.lock:
            self.streak += 1
            if self.streak >= 300 and self.rps < MAX_RPS:
                self.rps, self.streak = min(MAX_RPS, self.rps + 1), 0

    def slow(self, why):
        with self.lock:
            old, self.rps, self.streak = self.rps, max(1.0, self.rps / 2), 0
            self.next = time.time() + 10
        say(f"RATE: {why}, slowing {old:.1f} -> {self.rps:.1f} req/s and pausing 10s")


class Network:
    """When requests fail at the network level, one thread waits for the gateway."""

    def __init__(self):
        self.lock, self.up = threading.Lock(), threading.Event()
        self.up.set()

    def reachable(self):
        try:
            urllib.request.urlopen(urllib.request.Request(GATEWAY + "/v1/sports", headers=HEADERS),
                                   timeout=5).read()
            return True
        except Exception:
            return False

    def down(self):
        if not self.lock.acquire(blocking=False):   # someone else is already probing
            self.up.wait()
            return
        try:
            if self.reachable():
                return
            self.up.clear()
            since = time.time()
            say("PAUSED: Polymarket gateway unreachable, probing every 15s")
            while not self.reachable():
                if time.time() - since > 7200:
                    say("FAILED: gateway unreachable for 2 hours, stopping (re-run to resume)")
                    os._exit(2)
                time.sleep(15)
            say(f"RESUMED: gateway back after {fmt_dur(time.time() - since)}")
        finally:
            self.up.set()
            self.lock.release()


def load_markets(sports):
    reached, skipped, already, todo = {}, 0, 0, []
    if os.path.exists(INDEX):
        with open(INDEX, encoding="utf-8") as f:
            for r in csv.DictReader(f):   # append-only, so the last row per slug wins
                reached[r["slug"]] = int(r["end_ts"]) if r["status"] in FINAL else 0
    with open(MARKETS, encoding="utf-8") as f:
        for r in csv.DictReader(f):
            if r["sport"] not in sports or not r["game_start"] or not r["closed_at"]:
                continue
            if r["sport"] in FULL_GAME:
                if r["sports_market_type"] not in FULL_GAME[r["sport"]]:
                    continue
            elif r["bet_type"] != MATCH_WINNER.get(r["sport"], "aec"):
                continue
            if r["sport"] == "esports" and r["league"] not in ESPORTS_LEAGUES:
                continue
            start, close = ts(r["game_start"]), ts(r["closed_at"])
            if close <= start:
                skipped += 1
                continue
            a = min(ts(r["listed_at"]) if r["listed_at"] else start, start) - BEFORE
            b = close + AFTER
            if reached.get(r["slug"], 0) >= b:
                already += 1
                continue
            path = os.path.join(OUT, r["sport"].replace(" ", "_"), r["game_start"][:7], r["slug"] + ".json.gz")
            todo.append((r["slug"], r["sport"], a, b, path))
    todo.sort(key=lambda m: (sports.index(m[1]), -m[2]))
    return todo, already, skipped


def check(history, a, b):
    """Return a problem description, or '' if the points look sane."""
    for p in history:
        lp, sp, t = p.get("longPrice"), p.get("shortPrice"), p.get("timestamp")
        if not isinstance(t, (int, float)) or not a - 120 <= t <= b + 120:
            return f"timestamp {t} outside window {a}..{b}"
        for v in (lp, sp):
            if v is not None and not 0 <= v <= 1:
                return f"price {v} outside 0..1"
    return ""


class Run:
    def __init__(self, todo, rps, every):
        self.todo, self.rate, self.net, self.every = todo, Rate(rps), Network(), every
        self.counts, self.by_sport = collections.Counter(), collections.Counter()
        self.lock, self.warned, self.last_status, self.stop = threading.Lock(), 0, time.time(), False
        self.index = open(INDEX, "a", newline="", encoding="utf-8")
        self.writer = csv.writer(self.index)
        if os.path.getsize(INDEX) == 0:
            self.writer.writerow(INDEX_COLS)

    def record(self, slug, sport, status, a, b, history=()):
        with self.lock:
            self.counts[status] += 1
            self.by_sport[sport] += 1
            first = history[0]["timestamp"] if history else ""
            last = history[-1]["timestamp"] if history else ""
            if status != "retry_later":
                self.writer.writerow([slug, sport, status, len(history), first, last, a, b,
                                      dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")])
                self.index.flush()

    def warn(self, msg):
        with self.lock:
            self.counts["anomalies"] += 1
            self.warned += 1
            show = self.warned <= 5
        if show:
            say(f"WARN: {msg}")

    def fetch(self, m):
        slug, sport, a, b, path = m
        if self.stop:
            return
        for attempt in range(6):
            self.net.up.wait()
            self.rate.wait()
            try:
                req = urllib.request.Request(URL.format(slug=slug, a=a, b=b), headers=HEADERS)
                with urllib.request.urlopen(req, timeout=60) as r:   # multi-day windows run to ~1 MB
                    raw = r.read()
            except urllib.error.HTTPError as e:
                if e.code in (400, 404):
                    self.record(slug, sport, f"http{e.code}", a, b)
                    return
                if e.code in (403, 429):
                    self.rate.slow(f"HTTP {e.code}")
                else:   # 5xx and anything else: back off and retry
                    time.sleep(min(60, 2 ** attempt))
                continue
            except Exception:   # timeouts, resets, DNS: check the network, then retry
                self.net.down()
                time.sleep(1)
                continue
            self.rate.ok()
            try:
                history = json.loads(raw.decode("utf-8"))["history"]
                assert isinstance(history, list)
            except Exception:
                self.save(path, raw)
                self.warn(f"{slug}: unexpected response format: {raw[:150]!r}")
                self.record(slug, sport, "badformat", a, b)
                return
            self.save(path, raw)
            if not history:
                self.record(slug, sport, "empty", a, b)
                return
            problem = check(history, a, b)
            if problem:
                self.warn(f"{slug}: {problem}")
            self.record(slug, sport, "ok", a, b, history)
            return
        self.record(slug, sport, "retry_later", a, b)   # not written; next run retries it

    def save(self, path, raw):
        os.makedirs(os.path.dirname(path), exist_ok=True)
        tmp = path + ".tmp"
        with gzip.open(tmp, "wb") as f:
            f.write(raw)
        os.replace(tmp, path)

    def status(self, final=False):
        done = sum(v for k, v in self.counts.items() if k != "anomalies")
        el = time.time() - t0
        speed = done / el if el else 0
        left = len(self.todo) - done
        eta = fmt_dur(left / speed) if speed and not final else "-"
        c = self.counts
        say(f"{done:,}/{len(self.todo):,} done (ok {c['ok']:,}, empty {c['empty']:,}, "
            f"http4xx {c['http400'] + c['http404']:,}, badformat {c['badformat']:,}, "
            f"retry later {c['retry_later']:,}), {speed:.1f}/s, pacing {self.rate.rps:.1f} req/s, "
            f"ETA {eta}, anomalies {c['anomalies']:,}")

    def watchdog(self):
        while not self.stop:
            time.sleep(5)
            if time.time() - self.last_status >= self.every:
                self.last_status = time.time()
                self.status()
                free = shutil.disk_usage(OUT).free / 1e9
                if free < 2:
                    say(f"FAILED: only {free:.1f} GB disk free, stopping (re-run to resume)")
                    self.stop = True


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--limit", type=int, default=0)
    ap.add_argument("--sport", choices=SPORTS, nargs="+", help="one or more sports (default: all)")
    ap.add_argument("--workers", type=int, default=8)
    ap.add_argument("--rps", type=float, default=15.0)
    ap.add_argument("--every", type=int, default=60, help="seconds between status lines")
    args = ap.parse_args()

    os.makedirs(OUT, exist_ok=True)
    sports = args.sport or SPORTS
    todo, already, skipped = load_markets(sports)
    if args.limit:
        todo = todo[:args.limit]
    say(f"{len(todo):,} markets to fetch ({already:,} already done, {skipped:,} skipped as closed "
        f"before start), {args.workers} workers at {args.rps} req/s")
    if not todo:
        say("DONE: nothing to fetch")
        return
    run = Run(todo, args.rps, args.every)
    if not run.net.reachable():
        run.net.down()
    threading.Thread(target=run.watchdog, daemon=True).start()
    with ThreadPoolExecutor(args.workers) as pool:
        list(pool.map(run.fetch, todo))
    run.stop = True
    run.status(final=True)
    run.index.close()
    say(f"DONE: {fmt_dur(time.time() - t0)}, by sport {dict(run.by_sport)}; "
        f"retry-later markets are picked up by re-running")


if __name__ == "__main__":
    main()
