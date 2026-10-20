"""The shared /v1/ws/markets pool, against fake connections: batching, the per-connection cap, the runner's
unsubscribe mode and the recorder's keep mode, drops, and the backoff after failures."""
import asyncio
import json
from collections.abc import Awaitable, Callable
from typing import Any

import pytest

from polymarket import wspool
from polymarket.wspool import Conn, MarketPool, Settings

KEEP = Settings(backoff=5, max_backoff=60, unsubscribe=False)    # the recorder's mode


class FakeWS:
    """Records what is sent; messages, a drop (an exception) or the end are fed through the queue."""

    def __init__(self) -> None:
        self.sent: list[dict[str, Any]] = []
        self.queue: asyncio.Queue[Any] = asyncio.Queue()
        self.closed = False
        self.close_code: int | None = None
        self.close_reason = ""

    async def send(self, text: str) -> None:
        if self.closed:
            raise ConnectionError("sent on a closed connection")
        self.sent.append(json.loads(text))

    async def close(self) -> None:
        if not self.closed:
            self.closed, self.close_code = True, 1000
            await self.queue.put(None)

    def __aiter__(self) -> "FakeWS":
        return self

    async def __anext__(self) -> Any:
        item = await self.queue.get()
        if item is None:
            raise StopAsyncIteration
        if isinstance(item, Exception):
            raise item
        return item


class Harness:
    def __init__(self, monkeypatch: pytest.MonkeyPatch, settings: Settings = Settings(), fail: int = 0) -> None:
        self.opened: list[FakeWS] = []
        self.fail = fail
        self.messages: list[tuple[int, str]] = []
        self.batches: list[tuple[int, list[str]]] = []
        self.released: list[set[str]] = []
        self.lost: list[tuple[set[str], str]] = []
        self.errors: list[float] = []
        monkeypatch.setattr(wspool, "open_ws", self.open)
        self.pool = MarketPool(lambda c, raw, now: self.messages.append((c.id, raw)), settings,
                               on_subscribed=lambda c, slugs: self.batches.append((c.id, slugs)),
                               on_released=self.released.append,
                               on_lost=lambda c, reason: self.lost.append((c.markets, reason)),
                               on_error=lambda e, backoff: self.errors.append(backoff))

    async def open(self, path: str, **options: Any) -> FakeWS:
        assert path == "/v1/ws/markets"
        if self.fail:
            self.fail -= 1
            raise OSError("no network")
        ws = FakeWS()
        self.opened.append(ws)
        return ws


def run(test: Callable[[], Awaitable[None]]) -> None:
    asyncio.run(test())


def slugs(n: int, prefix: str = "m") -> set[str]:
    return {f"{prefix}{i:04d}" for i in range(n)}


def test_batches_of_100_and_four_pairs_per_connection(monkeypatch: pytest.MonkeyPatch) -> None:
    async def go() -> None:
        h = Harness(monkeypatch)
        h.pool.watch(slugs(950))
        assert await h.pool.sync()
        assert [len(b) for _, b in h.batches] == [100] * 9 + [50]
        assert [len(c.batches) for c in h.pool.conns] == [4, 4, 2]
        first = h.opened[0].sent[:2]
        assert first[0]["subscribe"]["requestId"] == "book-1"
        assert first[0]["subscribe"]["subscriptionType"] == "SUBSCRIPTION_TYPE_MARKET_DATA"
        assert first[1]["subscribe"]["requestId"] == "trades-1"
        assert first[1]["subscribe"]["subscriptionType"] == "SUBSCRIPTION_TYPE_TRADE"
        assert first[0]["subscribe"]["marketSlugs"] == sorted(slugs(950))[:100]
        assert h.pool.subscribed() == slugs(950) and not h.pool.missing()
        assert await h.pool.sync() and len(h.batches) == 10      # nothing new: nothing sent
    run(go)


def test_runner_mode_unsubscribes_a_batch_nobody_wants(monkeypatch: pytest.MonkeyPatch) -> None:
    async def go() -> None:
        h = Harness(monkeypatch)
        a, b = slugs(3, "a"), slugs(2, "b")
        h.pool.watch(a)
        await h.pool.sync()
        h.pool.watch(a | b)
        await h.pool.sync()
        ws = h.opened[0]
        assert len(h.opened) == 1 and sorted(h.pool.conns[0].batches) == [1, 2]
        h.pool.watch(b | {"a0001"})                  # batch 1 still has a wanted market: kept
        await h.pool.sync()
        assert not h.released
        h.pool.watch(b)
        await h.pool.sync()
        assert ws.sent[-2:] == [{"unsubscribe": {"requestId": "book-1"}}, {"unsubscribe": {"requestId": "trades-1"}}]
        assert h.released == [a] and h.pool.subscribed() == b and not ws.closed
        h.pool.watch(set())
        await h.pool.sync()
        assert h.released == [a, b] and ws.closed and not h.pool.conns and not h.lost
    run(go)


def test_recorder_mode_keeps_batches_until_the_connection_closes(monkeypatch: pytest.MonkeyPatch) -> None:
    async def go() -> None:
        h = Harness(monkeypatch, KEEP)
        a, b = slugs(3, "a"), slugs(2, "b")
        h.pool.watch(a | b)
        await h.pool.sync()
        h.pool.watch(b)
        await h.pool.sync()
        ws = h.opened[0]
        assert h.pool.subscribed() == a | b and not ws.closed and not h.released
        h.pool.watch(slugs(1, "c"))                  # every market on the connection has closed
        await h.pool.sync()
        assert ws.closed and not any("unsubscribe" in m for m in ws.sent)
        assert h.pool.subscribed() == slugs(1, "c") and len(h.opened) == 2
    run(go)


def test_a_drop_is_reported_and_its_markets_resubscribed(monkeypatch: pytest.MonkeyPatch) -> None:
    async def go() -> None:
        h = Harness(monkeypatch, KEEP)
        h.pool.watch(slugs(150))
        await h.pool.sync()
        h.pool.changed.clear()
        ws, cid = h.opened[0], h.pool.conns[0].id
        await ws.queue.put('{"marketData": {}}')
        await ws.queue.put(b'{"trade": {}}')
        await ws.queue.put(ConnectionResetError("gone"))
        await asyncio.sleep(0.01)
        assert h.messages == [(cid, '{"marketData": {}}'), (cid, '{"trade": {}}')]      # bytes arrive as text
        assert h.lost == [(slugs(150), "dropped (ConnectionResetError: gone)")]
        assert not h.pool.conns and h.pool.missing() == slugs(150) and h.pool.changed.is_set()
        await h.pool.sync()
        assert h.pool.subscribed() == slugs(150) and len(h.opened) == 2
        await h.pool.reopen()                        # what the recorder does after two silent minutes
        await asyncio.sleep(0.01)
        assert h.lost[-1] == (slugs(150), "closed (code 1000, '')") and not h.pool.conns
    run(go)


def test_failures_back_off_doubling_to_the_cap(monkeypatch: pytest.MonkeyPatch) -> None:
    async def go() -> None:
        h = Harness(monkeypatch, fail=7)
        h.pool.watch(slugs(5))
        for _ in range(7):
            assert not await h.pool.sync()
        assert h.errors == [1, 2, 4, 8, 16, 30, 30] and h.pool.retry_at > 0
        assert await h.pool.sync() and h.pool.backoff == 1 and h.pool.subscribed() == slugs(5)
    run(go)


def test_run_waits_out_the_backoff_then_retries(monkeypatch: pytest.MonkeyPatch) -> None:
    async def go() -> None:
        h = Harness(monkeypatch, Settings(backoff=0.05), fail=1)
        task = asyncio.create_task(h.pool.run())
        h.pool.watch(slugs(5))
        await asyncio.sleep(0.02)
        assert h.errors == [0.05] and not h.pool.conns
        await asyncio.sleep(0.1)
        assert h.pool.subscribed() == slugs(5)
        task.cancel()
    run(go)


def test_conn_markets_is_the_union_of_its_batches() -> None:
    c = Conn(FakeWS())  # type: ignore[arg-type]
    c.batches = {1: {"a", "b"}, 2: {"c"}}
    assert c.markets == {"a", "b", "c"}
