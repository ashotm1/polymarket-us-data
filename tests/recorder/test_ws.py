"""The websocket recorder's two pools: the matches' and the up/down windows'."""
import asyncio
import json
import time

import pytest

from polymarket import updown
from recorder import ws


@pytest.fixture
def rec(monkeypatch, tmp_path):
    monkeypatch.setattr(ws, "OUT", str(tmp_path / "matches"))
    monkeypatch.setattr(ws, "UPDOWN_OUT", str(tmp_path / "updown"))
    monkeypatch.setattr(ws, "load_leagues", lambda: {"atp"})
    lines = []
    monkeypatch.setattr(ws, "log", lambda kind, text: lines.append((kind, text)))
    r = ws.Recorder()
    r.lines = lines
    return r


def test_each_pool_writes_into_its_own_tree(rec):
    class Conn:
        id = 1
    for name, slug in (("matches", "aec-atp-a-b-2026-12-24"), ("up/down", "cpc-btc-updown-5m-2026-12-24-1045z")):
        raw = json.dumps({"subscriptionType": "SUBSCRIPTION_TYPE_MARKET_DATA", "marketData": {"marketSlug": slug}})
        rec.on_message(name, Conn(), raw, 1000.0)
    for name in rec.pools:
        assert len(rec.out[name, "book"].lines) == 1 and not rec.out[name, "other"].lines
    assert "aec-atp" in rec.out["matches", "book"].lines[0] and "btc" in rec.out["up/down", "book"].lines[0]
    assert rec.heard == {"aec-atp-a-b-2026-12-24", "cpc-btc-updown-5m-2026-12-24-1045z"}


def test_a_silent_pool_is_reopened_though_the_other_one_talks(rec, monkeypatch):
    reopened = []
    for name, pool in rec.pools.items():
        pool.conns = [type("C", (), {"markets": set(), "batches": {}})()]

        async def reopen(name=name):
            reopened.append(name)
        monkeypatch.setattr(pool, "reopen", reopen)
    monkeypatch.setattr(ws, "FLUSH", 0.01)
    rec.last_msg = {"matches": time.time() - ws.SILENT - 5, "up/down": time.time()}

    async def go():
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(rec.status(), 0.05)
    asyncio.run(go())
    assert reopened == ["matches"]
    assert [t for k, t in rec.lines if k == "STALL"][0].startswith("matches: no message for 125s")


def test_the_clock_keeps_the_up_down_pool_on_the_windows_of_now(rec, monkeypatch):
    t = 1798109340.0                                   # 2026-12-24 10:49:00 UTC: the next 5m window is 60 s away
    monkeypatch.setattr(ws.time, "time", lambda: t)

    async def go():
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(rec.clock(), 0.05)
    asyncio.run(go())
    five = sorted(s for s in rec.updown.wanted if "-5m-" in s)
    assert five == ["cpc-btc-updown-5m-2026-12-24-1045z"]
    monkeypatch.setattr(ws.time, "time", lambda: t + 1)
    asyncio.run(go())
    assert len([s for s in rec.updown.wanted if "-5m-" in s]) == 2 and all(updown.parse(s) for s in rec.updown.wanted)
    assert not rec.pool.wanted
