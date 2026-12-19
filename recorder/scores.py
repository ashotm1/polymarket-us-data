#!/usr/bin/env python3
"""Record live scores for tennis, table tennis, esports and efootball (eSoccer), as Polymarket shows them.

    .venv/Scripts/python.exe -m recorder.scores

Polymarket serves only the current score of each event, never its history,
so the history has to be recorded as it happens. This goes with
ws.py: prices from the websocket, scores from here, lined up by
time afterwards.

- Every POLL seconds, GET /v2/sports/<sport>/events?limit=50 for each sport
  (public, no key). Live events come first in that list, so the first page
  holds all of them; if all 50 are live the next page is read too (the same
  rule as the runner's, in polymarket/polling.py). This list is not cached
  (cf-cache-status DYNAMIC). The per-event endpoint
  /v1/events/slug/<slug> is cached by Cloudflare for up to 30 s, so it is
  only used once, about a minute after a live event leaves the list, to catch
  its final state.
- A line is written only when an event's state changes: score, period, live,
  ended or anything in eventState (server, set scores, ...). eventState's
  updatedAt is Polymarket's own update time; recv minus it is how late we saw
  the change (STATUS reports the median). This says nothing about how late
  Polymarket itself is versus the match.
- Output: data/raw/scores/<UTC date>/<UTC hour>.jsonl.gz, one gzip member
  per minute (as in ws.py; storage.py HourlyGzip), lines:
    {"recv": <arrival, unix s>, "sport": ..., "kind": "new", "event": {...}}
        the first time an event is seen: the event without its tag lists,
        with market slugs and teams (id, name, abbreviation) kept;
    {"recv": ..., "sport": ..., "kind": "state", "slug": ..., "score": ...,
     "period": ..., "live": ..., "ended": ..., "eventState": {...}}
        every change after that.
- Logs in data/raw/scores/logs/: record-<local date>.log (everything, STATUS
  every minute) and problems.log (ERROR, START, STOP). A sport that keeps
  failing is logged at most every 5 minutes, and once when it recovers.
- Restarts itself 30 s after a crash; a lock file (scores.lock) makes a
  second copy exit. recorder/run_scores.pyw runs it with no window and
  recorder/install_startup.ps1 adds it to Startup.
"""
import gzip
import json
import os
import statistics
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor

from polymarket import GATEWAY
from polymarket.isotime import try_iso_time
from polymarket.polling import PAGE, FailureLog, last_page
from runtime import ROOT
from runtime.logfile import LogFile
from runtime.process import keep_running, single_instance

from .storage import HourlyGzip

OUT =os.path.join(ROOT, "data", "raw", "scores")
LOGS = os.path.join(OUT, "logs")
SPORTS = ("tennis", "table-tennis", "esports", "efootball")
POLL = 2              # seconds between polls of each sport's list
FLUSH = 60            # seconds between writes (and STATUS lines)
FINAL_AFTER = 60      # fetch an event's final state this long after it leaves the list (cache is 30 s)
FORGET = 6 * 3600     # drop remembered states of events unseen this long
STATE_KEYS = ("score", "period", "live", "ended", "eventState")
DROP = ("tags", "primaryTag", "chatChannel", "metadata")   # bulky and not about the match

log = LogFile(LOGS, "record", ("STATUS",)).write


def get(path):
    req = urllib.request.Request(GATEWAY + path, headers={"User-Agent": "polymarket-us-data",
                                                          "Accept-Encoding": "gzip"})
    with urllib.request.urlopen(req, timeout=10) as r:
        body = r.read()
        if r.headers.get("Content-Encoding") == "gzip":
            body = gzip.decompress(body)
    return json.loads(body)


def fetch_sport(sport):
    """All live events of a sport plus the next few upcoming ones."""
    events, off = [], 0
    while True:
        page = get(f"/v2/sports/{sport}/events?limit={PAGE}&offset={off}").get("events", [])
        events += page
        if last_page(page):
            return events
        off += PAGE


def slim(e):
    e = {k: v for k, v in e.items() if k not in DROP}
    e["markets"] = [m.get("slug") for m in e.get("markets", [])]
    e["teams"] = [{k: t.get(k) for k in ("id", "name", "abbreviation")} for t in e.get("teams", [])]
    return e


class Recorder:
    def __init__(self):
        self.last = {}        # slug -> (state dict, last seen)
        self.live = {}        # slug -> sport, for events live at the last poll
        self.gone = {}        # slug -> (sport, time it left the list while live)
        self.out = HourlyGzip(OUT)
        self.failures = FailureLog(lambda text: log("ERROR", text))
        self.changes, self.polls, self.lags = 0, 0, []

    def write(self, line):
        self.out.add(json.dumps(line, separators=(",", ":")) + "\n")

    def see(self, sport, e, now):
        slug = e.get("slug")
        if not slug:
            return
        state = {k: e.get(k) for k in STATE_KEYS}
        old = self.last.get(slug)
        if old is None:
            self.write({"recv": now, "sport": sport, "kind": "new", "event": slim(e)})
        elif self.differs(old[0], state):
            self.write({"recv": now, "sport": sport, "kind": "state", "slug": slug, **state})
            self.changes += 1
            t = try_iso_time((state.get("eventState") or {}).get("updatedAt"))
            if t:
                self.lags.append(now - t)
        self.last[slug] = (state, now)

    @staticmethod
    def differs(a, b):
        """Changed in anything but eventState's updatedAt (it ticks without a change)."""
        strip = lambda s: {**s, "eventState": {k: v for k, v in (s.get("eventState") or {}).items()
                                               if k != "updatedAt"}}
        return strip(a) != strip(b)

    def poll(self, pool):
        now = time.time()
        results = dict(zip(SPORTS, pool.map(self.try_fetch, SPORTS)))
        live = {}
        for sport, events in results.items():
            if events is None:
                live.update({s: sp for s, sp in self.live.items() if sp == sport})   # unknown, keep as is
                continue
            for e in events:
                self.see(sport, e, now)
                if e.get("live"):
                    live[e["slug"]] = sport
        for slug, sport in self.live.items():
            if slug not in live and results.get(sport) is not None:
                seen = {e.get("slug") for e in results[sport]}
                if slug not in seen:
                    self.gone[slug] = (sport, now)
        for slug in live:
            self.gone.pop(slug, None)
        self.live = live
        self.polls += 1

    def try_fetch(self, sport):
        try:
            events = fetch_sport(sport)
        except Exception as e:
            self.failures.failed(sport, e, time.time())
            return None
        self.failures.recovered(sport, time.time())
        return events

    def finals(self):
        """Events that left the list while live: read their last state once from the per-event endpoint."""
        now = time.time()
        for slug, (sport, left) in list(self.gone.items()):
            if now - left < FINAL_AFTER:
                continue
            del self.gone[slug]
            try:
                e = get(f"/v1/events/slug/{slug}")
                e = e.get("event", e)
            except Exception as ex:
                log("ERROR", f"final state of {slug}: {type(ex).__name__}: {str(ex)[:200]}")
                continue
            self.see(sport, e, time.time())

    def status(self):
        lag = f"{statistics.median(self.lags):.1f}s" if self.lags else "-"
        log("STATUS", f"{len(self.live)} live ({', '.join(f'{s} {list(self.live.values()).count(s)}' for s in SPORTS)}), "
                      f"{self.polls} polls, {self.changes} changes, median lag behind Polymarket {lag}, "
                      f"{len(self.last)} events known, {self.out.bytes / 1e6:.1f} MB written")
        self.changes, self.polls, self.lags = 0, 0, []
        cutoff = time.time() - FORGET
        self.last = {s: v for s, v in self.last.items() if v[1] >= cutoff}

    def run(self):
        log("START", f"pid {os.getpid()}, writing to {OUT}")
        next_flush = time.time() + FLUSH
        try:
            with ThreadPoolExecutor(len(SPORTS)) as pool:
                while True:
                    started = time.time()
                    self.poll(pool)
                    self.finals()
                    if time.time() >= next_flush:
                        self.out.flush()
                        self.status()
                        next_flush += FLUSH
                    time.sleep(max(0.0, POLL - (time.time() - started)))
        finally:
            self.out.flush()


def main():
    """Run until stopped; after a crash, log it and start again 30 s later."""
    os.makedirs(OUT, exist_ok=True)
    lock = single_instance(os.path.join(OUT, "scores.lock"))
    if lock is None:
        log("START", f"pid {os.getpid()}: another score recorder is already running, exiting")
        return
    keep_running(lambda: Recorder().run(),
                 crashed=lambda tb: log("ERROR", "score recorder crashed, restarting in 30 s: " + tb),
                 stopped=lambda: log("STOP", "score recorder stopped"))


if __name__ == "__main__":
    main()
