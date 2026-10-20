"""Subscriptions to /v1/ws/markets for a changing set of markets, shared by the runner and the recorder.

trader/market_stream.py parses books and trades on top of it; recorder/ws.py
writes the raw messages to files. The pool itself only keeps the
subscriptions in line with `wanted` and hands every message to on_message.

- Markets go in batches of up to BATCH, each a pair of subscriptions:
  MARKET_DATA (the full L2 book, resent in full on every change; it also
  carries best bid/ask, last trade and stats) and TRADE (every fill; the book
  only shows the last one). requestIds are "book-<n>" and "trades-<n>", so a
  batch can be unsubscribed by name. The docs say 100 markets per
  subscription; not enforced (tested with 150), but batches are kept at 100.
- A connection holds at most PAIRS pairs: the server refuses the 11th
  subscription with "max subscriptions per connection reached" (found
  2026-10-17; not in the docs). A new connection opens when all are full.
- A connection none of whose markets is wanted any more is closed. With
  `unsubscribe` (the runner), a batch is also unsubscribed as soon as none of
  its markets is wanted; without it (the recorder), a batch stays until its
  connection closes.
- When a connection closes or drops by itself, on_lost is told and its
  markets that are still wanted are subscribed again on another connection.
- sync() makes one attempt. A failure leaves what was done in place, goes to
  on_error, and the next attempt waits out a backoff that doubles up to a cap.
  run() calls sync() when `wanted` changes or a connection is lost, and every
  2 s regardless.

Subscribing the same markets on several connections with one key works
(tested 2026-10-17, identical data), so the runner and the recorder each keep
their own pool and neither can break the other.
"""
import asyncio
import json
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from typing import Any

from websockets.asyncio.client import ClientConnection

from .wsconn import open_ws

PATH = "/v1/ws/markets"
BATCH = 100           # markets per subscription (documented cap)
PAIRS = 4             # subscription pairs per connection; the server stops at 10 subscriptions
KINDS = (("book", "SUBSCRIPTION_TYPE_MARKET_DATA"), ("trades", "SUBSCRIPTION_TYPE_TRADE"))


@dataclass(frozen=True)
class Settings:
    """Defaults are the runner's; the recorder passes its own."""
    ws: Mapping[str, Any] = field(default_factory=dict)   # connect options over wsconn.FAST
    backoff: float = 1.0          # wait after a failed attempt, doubling with each failure in a row
    max_backoff: float = 30.0
    unsubscribe: bool = True      # unsubscribe a batch once none of its markets is wanted


class Conn:
    """One websocket connection and the batches subscribed on it."""
    count = 0

    def __init__(self, ws: ClientConnection) -> None:
        Conn.count += 1
        self.id = Conn.count
        self.ws = ws
        self.batches: dict[int, set[str]] = {}     # batch number -> its markets
        self.task: asyncio.Task[None] | None = None

    @property
    def markets(self) -> set[str]:
        return set[str]().union(*self.batches.values())


def _ignore(*args: object) -> None:
    return None


class MarketPool:
    def __init__(self, on_message: Callable[[Conn, str, float], None], settings: Settings = Settings(), *,
                 on_subscribed: Callable[[Conn, list[str]], None] = _ignore,
                 on_released: Callable[[set[str]], None] = _ignore,
                 on_lost: Callable[[Conn, str], None] = _ignore,
                 on_error: Callable[[Exception, float], None] = _ignore) -> None:
        """on_message(conn, text, arrival time) for every message; on_subscribed(conn, slugs) after each batch;
        on_released(slugs) when a batch is unsubscribed; on_lost(conn, reason) when a connection closes or drops
        by itself (conn.markets still lists what it had); on_error(exception, backoff) when an attempt fails."""
        self.on_message, self.settings = on_message, settings
        self.on_subscribed, self.on_released, self.on_lost, self.on_error = on_subscribed, on_released, on_lost, on_error
        self.wanted: set[str] = set()
        self.conns: list[Conn] = []
        self.batches = 0
        self.backoff = settings.backoff
        self.retry_at = 0.0
        self.changed = asyncio.Event()
        # run() and a caller's own sync() must not both subscribe a market: the server refuses a slug that is
        # already subscribed ("slug already subscribed"), so what is missing is worked out inside the lock
        self.lock = asyncio.Lock()

    def watch(self, slugs: set[str]) -> None:
        if slugs != self.wanted:
            self.wanted = set(slugs)
            self.changed.set()

    def subscribed(self) -> set[str]:
        return set[str]().union(*(c.markets for c in self.conns))

    def missing(self) -> set[str]:
        """Wanted but not (or no longer) subscribed."""
        return self.wanted - self.subscribed()

    async def run(self) -> None:
        while True:
            wait = self.retry_at - time.time()
            if wait > 0:
                await asyncio.sleep(wait)        # after a failure, wait out the backoff whatever changes
            else:
                try:
                    await asyncio.wait_for(self.changed.wait(), timeout=2.0)
                except TimeoutError:
                    pass
                if time.time() < self.retry_at:  # an attempt made elsewhere failed meanwhile
                    continue
            self.changed.clear()
            await self.sync()

    async def sync(self) -> bool:
        """One attempt to bring the subscriptions in line with `wanted`; False if it failed."""
        async with self.lock:
            try:
                await self.release()
                new = sorted(self.wanted - self.subscribed())
                for i in range(0, len(new), BATCH):
                    await self.subscribe(new[i:i + BATCH])
                    self.backoff = self.settings.backoff
            except Exception as e:
                self.retry_at = time.time() + self.backoff
                self.on_error(e, self.backoff)
                self.backoff = min(self.backoff * 2, self.settings.max_backoff)
                return False
            self.backoff = self.settings.backoff
            return True

    async def release(self) -> None:
        for c in list(self.conns):
            if self.settings.unsubscribe:
                for n, slugs in list(c.batches.items()):
                    if not slugs & self.wanted:
                        for name, _ in KINDS:
                            await c.ws.send(json.dumps({"unsubscribe": {"requestId": f"{name}-{n}"}}))
                        del c.batches[n]
                        self.on_released(slugs)
            if not c.markets & self.wanted:
                await self.close(c)

    async def subscribe(self, slugs: list[str]) -> None:
        c = next((c for c in self.conns if len(c.batches) < PAIRS), None) or await self.open()
        self.batches += 1
        for name, kind in KINDS:
            await c.ws.send(json.dumps({"subscribe": {"requestId": f"{name}-{self.batches}",
                                                      "subscriptionType": kind, "marketSlugs": slugs}}))
        c.batches[self.batches] = set(slugs)
        self.on_subscribed(c, slugs)

    async def open(self) -> Conn:
        c = Conn(await open_ws(PATH, **self.settings.ws))
        c.task = asyncio.create_task(self.read(c))
        self.conns.append(c)
        return c

    async def close(self, c: Conn) -> None:
        self.conns.remove(c)
        if c.task:
            c.task.cancel()
        await c.ws.close()

    async def reopen(self) -> None:
        """Close every connection; each is then lost like a drop, and its markets subscribed again."""
        for c in list(self.conns):
            await c.ws.close()

    async def read(self, c: Conn) -> None:
        try:
            async for raw in c.ws:
                self.on_message(c, raw if isinstance(raw, str) else raw.decode("utf-8"), time.time())
            reason = f"closed (code {c.ws.close_code}, {c.ws.close_reason!r})"
        except asyncio.CancelledError:
            return
        except Exception as e:
            reason = f"dropped ({type(e).__name__}: {str(e)[:150]})"
        if c in self.conns:
            self.conns.remove(c)
            self.on_lost(c, reason)
            self.changed.set()
