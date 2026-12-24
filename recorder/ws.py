#!/usr/bin/env python3
"""Record the live websocket stream for every in-scope match and the Bitcoin up/down markets, as sent.

    .venv/Scripts/python.exe -m recorder.ws

Scope: every market (all bet types, not just match winners) on tennis, table
tennis, esports and efootball (the app's eSoccer) matches, from 30 minutes
before the scheduled start until it closes. Sport comes from the league in the
slug (<type>-<league>-...), looked up in data/derived/league_stats.csv, or, for
leagues too new to be in it, from sportsMarketType naming the sport. And the
up/down windows of polymarket/updown.py (Bitcoin 5m, 15m, 1h, 1d), around the
clock, from BEFORE s before each window starts to AFTER s after it ends.

- Every 10 minutes the open market list is paged through to find matches that
  are live or about to start. The list ignores filters and ordering, so the
  whole list is read each time (~84k markets, 1-2 minutes), in a thread so
  the streams keep being read meanwhile.
- Connections to /v1/ws/markets need the API key from .env. The subscriptions
  are kept by the pool the runner uses too (polymarket/wspool.py): batches of up
  to 100 markets, each a MARKET_DATA (full L2 book, resent in full on every
  change; it also carries best bid/ask, last trade and stats, so the lite
  stream is not needed) and TRADE (every fill; the book only shows the last
  one) subscription pair, at most 4 pairs per connection because the server
  refuses the 11th subscription (found 2026-10-17; not in the docs). Here a
  connection is closed once every market on it has closed; nothing is
  unsubscribed before that.
- The up/down windows have a pool of their own (their slugs follow the clock, so
  no list is read), which unsubscribes a window once it is over: a new 5m window
  comes every 5 minutes, and a connection kept until its last market closes
  would collect finished ones. Its messages go to a tree of their own with the
  same layout, data/updown/raw/ws/<channel>/...: four markets that never stop
  weigh as much as all the matches together, and apart from them the matches'
  hour files, and the silences read from them, stay what they were. The books
  run near the feed's ceiling of about 10 messages a second per market.
- Output: data/raw/ws/<channel>/<UTC date>/<UTC hour>.jsonl.zst, with channel
  book (MARKET_DATA), trades (TRADE) or other (errors and anything else), one
  line per message: {"recv": <arrival, unix s>, "msg": <the server's message,
  untouched>}. Split by channel so trades (small) can be read without
  decompressing books (~95% of the bytes). Files written before 2026-10-17
  20:00 EDT mix all channels in data/raw/ws/<UTC date>/<UTC hour>.jsonl.*.
  Buffered and compressed once a minute into the hour file's zstd frame as
  whole blocks (storage.py HourlyZstd), on a thread of its own: a save takes
  0.1-0.8 s, but took 5-20 s on 2026-12-24 while the laptop was short of memory,
  and then nothing was read meanwhile. A crash loses at most a minute and
  what was written stays readable; a restart starts the hour's next part
  (<hour>.1.jsonl.zst). Files go by write time, so an hour's file can start
  with up to a minute of the previous hour; every line keeps its own times.
  zstd with long-range matching shrinks books ~90-100x, 5-9.5x smaller than
  the gzip used until 2026-12-05 (those hours were recompressed byte for byte,
  recorder/recompress.py). ws_to_parquet.py turns finished hours into Parquet
  tables for analysis.
- Logs in data/raw/ws/logs/: record-<local date>.log has everything: STATUS
  every minute (including how many subscribed markets have sent data) and
  REFRESH every pass. problems.log has only what needs attention: NODATA (a
  market subscribed over two minutes ago has sent nothing, i.e. the server
  ignored the subscription), SUBERROR (the server refused one), RECONNECT,
  STALL, NEWTYPE (a message kind not seen before), ERROR, START and STOP.
  Coverage is tracked here because rescanning the saved files to check it
  means decompressing gigabytes. Keys are never logged.
- A dropped connection's markets are resubscribed on a fresh connection;
  failed subscriptions are retried with backoff (5 s doubling, capped at 1
  minute; the drops seen so far were the laptop's network, not the server).
  If nothing arrives on any connection of a pool for two minutes, all of that
  pool's are reopened. Each pool's silence is counted apart: the up/down books
  never stop, so together they would hide that the matches' had.
- The subscribed list is saved to subscribed.json, so a restart subscribes
  straight away instead of waiting for the first market-list pass.
- If the recorder crashes it logs ERROR and STOP and starts again 30 s later.
  A lock file (recorder.lock) makes a second copy exit at once.
- To run it in the background with no window, independent of any terminal
  or editor, use recorder/run_ws.pyw; recorder/install_startup.ps1 adds a
  Startup shortcut so it also starts at login.
"""
import asyncio
import csv
import json
import os
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from datetime import datetime, timezone

from polymarket import GATEWAY, updown
from polymarket.isotime import iso_time
from polymarket.wspool import MarketPool, Settings
from runtime import ROOT
from runtime.logfile import LogFile
from runtime.process import keep_running, load_env, single_instance

from .storage import LONG, PLAIN, HourlyZstd

OUT =os.path.join(ROOT, "data", "raw", "ws")
LOGS = os.path.join(OUT, "logs")
STATE = os.path.join(OUT, "subscribed.json")
UPDOWN_OUT = os.path.join(ROOT, "data", "updown", "raw", "ws")
CHANNELS = {"SUBSCRIPTION_TYPE_MARKET_DATA": "book", "SUBSCRIPTION_TYPE_TRADE": "trades"}
ROUTINE = ("STATUS", "REFRESH")   # everything else also goes to problems.log
SPORTS = ("tennis", "table tennis", "esports", "efootball")
LEAD = 30 * 60       # subscribe this long before the scheduled start
REFRESH = 600         # seconds between market-list refreshes
FLUSH = 60            # seconds between writes (and STATUS lines)
SILENT = 120          # reopen a pool's connections if nothing arrives on them for this long
BEFORE, AFTER = 60, 120   # an up/down window is subscribed from this long before its start to this long after its end
CLOCK = 5             # seconds between looks at the clock for the up/down windows
# the library's connection defaults (pings every 20 s, 1 MiB messages) but 30 s to open; batches stay
# subscribed until their connection closes
SETTINGS = Settings(ws={"open_timeout": 30, "ping_interval": 20, "ping_timeout": 20, "max_size": 2 ** 20},
                    backoff=5, max_backoff=60, unsubscribe=False)
UPDOWN_SETTINGS = replace(SETTINGS, unsubscribe=True)

log = LogFile(LOGS, "record", ROUTINE).write


def load_leagues():
    with open(os.path.join(ROOT, "data", "derived", "league_stats.csv"), encoding="utf-8") as f:
        return {r["league"] for r in csv.DictReader(f) if r["sport"] in SPORTS}


def in_scope(m, leagues):
    parts = m.get("slug", "").split("-")
    smt = (m.get("sportsMarketType") or "").lower()
    return len(parts) > 1 and (parts[1] in leagues or any(w in smt for w in ("tennis", "esports", "efootball")))


def find_markets(leagues):
    """Open in-scope markets whose start is at most LEAD seconds away."""
    now = time.time()
    found, off, empty = set(), 0, 0
    while empty < 3:   # an empty page can appear mid-list, so stop after three
        req = urllib.request.Request(f"{GATEWAY}/v1/markets?closed=false&limit=500&offset={off}",
                                     headers={"User-Agent": "polymarket-us-data"})
        for attempt in range(5):
            try:
                with urllib.request.urlopen(req, timeout=30) as r:
                    ms = json.load(r).get("markets", [])
                break
            except Exception:
                time.sleep(2 ** attempt)
        else:
            raise RuntimeError(f"market list page {off} failed 5 times")
        empty = 0 if ms else empty + 1
        off += 500
        for m in ms:
            s, gs = m.get("slug", ""), m.get("gameStartTime")
            if gs and in_scope(m, leagues) and iso_time(gs) - now <= LEAD:
                found.add(s)
        time.sleep(0.1)
    return found


class Recorder:
    def __init__(self):
        self.last_msg = {"matches": time.time(), "up/down": time.time()}     # pool name -> its last arrival
        self.pool = self.new_pool("matches", SETTINGS)
        self.updown = self.new_pool("up/down", UPDOWN_SETTINGS)
        self.pools = {"matches": self.pool, "up/down": self.updown}
        # books need the long window (each message nearly repeats its market's last one, often far back);
        # trades and other are small, so they skip its 128 MB of memory
        self.out = {(name, c): HourlyZstd(os.path.join(folder, c), LONG if c == "book" else PLAIN)
                    for name, folder in (("matches", OUT), ("up/down", UPDOWN_OUT)) for c in ("book", "trades", "other")}
        self.writer = ThreadPoolExecutor(1, thread_name_prefix="save")      # one, so saves stay in order
        self.kinds = set()
        self.count = {}
        self.leagues = load_leagues()
        self.heard = set()        # markets that have sent at least one message
        self.since = {}           # slug -> when it was subscribed
        self.flagged = set()      # silent markets already reported

    def new_pool(self, name, settings):
        return MarketPool(lambda c, raw, now: self.on_message(name, c, raw, now), settings,
                          on_subscribed=self.on_subscribed, on_lost=self.on_lost,
                          on_error=lambda e, backoff: self.on_error(name, e, backoff))

    async def save(self):
        """Write what has arrived since the last save, on a thread of its own, so messages keep being read (and get
        their true arrival time) however long the disk and the processor take."""
        now = datetime.now(timezone.utc)
        batches = [(f, f.take()) for f in self.out.values()]

        def write():
            for f, lines in batches:
                f.write(lines, now)

        await asyncio.get_running_loop().run_in_executor(self.writer, write)

    def finish(self):
        """The last save: wait for one still being written, write the rest and finish each file's frame (a restart
        starts the next part)."""
        self.writer.shutdown(wait=True)
        for f in self.out.values():
            f.flush()
            f.close()

    def on_message(self, name, c, raw, now):
        self.last_msg[name] = now
        try:
            m = json.loads(raw)
        except ValueError:
            m = {}
        if "error" in m:
            kind = "error"
            log("SUBERROR", f"conn {c.id}: {raw[:300]}")
        else:
            kind = m.get("subscriptionType") or next(iter(m), "unparsable")
            for v in m.values():
                if isinstance(v, dict) and "marketSlug" in v:
                    self.heard.add(v["marketSlug"])
        self.out[name, CHANNELS.get(kind, "other")].add(f'{{"recv":{now:.3f},"msg":{raw}}}\n')
        self.count[kind] = self.count.get(kind, 0) + 1
        if kind not in self.kinds:
            self.kinds.add(kind)
            if kind not in ("SUBSCRIPTION_TYPE_MARKET_DATA", "SUBSCRIPTION_TYPE_TRADE", "error"):
                log("NEWTYPE", f"{kind}: {raw[:300]}")

    def on_subscribed(self, c, slugs):
        now = time.time()
        for s in slugs:
            self.since.setdefault(s, now)

    def on_lost(self, c, reason):
        log("RECONNECT", f"conn {c.id} {reason}, resubscribing its {len(c.markets)} markets")

    def on_error(self, name, e, backoff):
        log("RECONNECT", f"{name}: could not subscribe ({type(e).__name__}: {str(e)[:150]}), "
                         f"{len(self.pools[name].missing())} markets waiting, retry in {backoff:.0f}s")

    def save_state(self):
        with open(STATE, "w") as f:
            json.dump({"saved": time.time(), "markets": sorted(self.pool.wanted)}, f)

    async def refresher(self):
        while True:
            t0 = time.time()
            try:
                found = await asyncio.to_thread(find_markets, self.leagues)
            except Exception as e:
                log("ERROR", f"market list: {type(e).__name__}: {e}"[:500])
                await asyncio.sleep(60)
                continue
            gone = self.pool.wanted - found
            new = len(found - self.pool.subscribed())
            self.pool.watch(found)
            await self.pool.sync()      # closes connections whose markets have all closed, subscribes the new
            self.save_state()
            log("REFRESH", f"{len(found)} in scope ({new} new, {len(gone)} closed) in {time.time() - t0:.0f}s, "
                           f"{len(self.pool.conns)} connections")
            await asyncio.sleep(max(0, REFRESH - (time.time() - t0)))

    async def clock(self):
        """Keep the up/down pool on the windows of now."""
        while True:
            now = time.time()
            self.updown.watch({w.slug for w in updown.between(now - AFTER, now + BEFORE)})
            await asyncio.sleep(CLOCK)

    async def status(self):
        while True:
            await asyncio.sleep(FLUSH)
            await self.save()
            now = time.time()
            subscribed, parts = set(), []
            for name, pool in self.pools.items():
                have, waiting = pool.subscribed(), pool.missing()
                subscribed |= have
                parts.append(f"{name}: {len(have)} markets on {len(pool.conns)} connections"
                             f"{f', {len(waiting)} waiting' if waiting else ''}, {len(have & self.heard)} have sent "
                             f"data, last message {now - self.last_msg[name]:.0f}s ago")
            log("STATUS", f"{'; '.join(parts)}; last minute {self.count}, "
                          f"{sum(f.bytes for f in self.out.values()) / 1e6:.1f} MB raw written")
            # every subscription answers with an opening snapshot within seconds, so silence
            # after two minutes means the server ignored it (as with the subscription cap)
            silent = sorted(s for s in subscribed - self.heard - self.flagged if now - self.since.get(s, now) > 120)
            self.flagged |= set(silent)   # report each market once
            if silent:
                log("NODATA", f"{len(silent)} markets subscribed over 2 min ago have sent nothing, e.g. {silent[:3]}")
            self.count = {}
            for name, pool in self.pools.items():
                quiet = now - self.last_msg[name]
                if pool.conns and quiet > SILENT:
                    log("STALL", f"{name}: no message for {quiet:.0f}s, reopening {len(pool.conns)} connections")
                    await pool.reopen()       # each reader sees the close and the pool resubscribes its markets
                    self.last_msg[name] = time.time()

    async def run(self):
        try:
            load_env()
            log("START", f"pid {os.getpid()}, writing to {OUT}")
            if os.path.exists(STATE):
                with open(STATE) as f:
                    s = json.load(f)
                if time.time() - s["saved"] < 2 * REFRESH:
                    self.pool.watch(set(s["markets"]))
                    log("START", f"resubscribing {len(self.pool.wanted)} markets saved "
                                 f"{time.time() - s['saved']:.0f}s ago")
            if self.pool.wanted:
                await self.pool.sync()
            await asyncio.gather(self.refresher(), self.clock(), self.status(), *(p.run() for p in self.pools.values()))
        finally:
            self.finish()


def main():
    """Run until stopped; after a crash, log it and start again 30 s later."""
    os.makedirs(OUT, exist_ok=True)
    lock = single_instance(os.path.join(OUT, "recorder.lock"))
    if lock is None:
        log("START", f"pid {os.getpid()}: another recorder is already running, exiting")
        return
    keep_running(lambda: asyncio.run(Recorder().run()),
                 crashed=lambda tb: log("ERROR", "recorder crashed, restarting in 30 s: " + tb),
                 stopped=lambda: log("STOP", "recorder stopped"))


if __name__ == "__main__":
    main()
