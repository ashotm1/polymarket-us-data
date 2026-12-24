"""The up/down windows: slugs, spans, and which are trading at a moment."""
from datetime import datetime, timezone

import pytest

from polymarket import updown
from polymarket.updown import Window, at, between, is_updown, parse


def utc(s: str) -> float:
    return datetime.fromisoformat(s).replace(tzinfo=timezone.utc).timestamp()


@pytest.mark.parametrize("slug, start, end", [
    ("cpc-btc-updown-5m-2026-12-24-1045z", "2026-12-24 10:45", "2026-12-24 10:50"),
    ("cpc-btc-updown-15m-2026-12-24-1045z", "2026-12-24 10:45", "2026-12-24 11:00"),
    ("cpc-btc-updown-1h-2026-12-24-1000z", "2026-12-24 10:00", "2026-12-24 11:00"),
    ("cpc-btc-updown-1d-2026-12-23-2200z", "2026-12-23 22:00", "2026-12-24 22:00"),     # winter: 17:00 = 22:00 UTC
    ("cpc-btc-updown-1d-2026-10-19-2100z", "2026-10-19 21:00", "2026-10-20 21:00"),     # summer: 17:00 = 21:00 UTC
    ("cpc-btc-updown-1d-2026-10-31-2100z", "2026-10-31 21:00", "2026-11-01 22:00"),     # the clocks go back: 25 h
])
def test_a_slug_and_its_window_give_each_other(slug: str, start: str, end: str) -> None:
    w = parse(slug)
    assert w is not None and (w.start, w.end) == (utc(start), utc(end))
    assert w.slug == slug and w.event_slug == slug.removeprefix("cpc-") and is_updown(slug)


@pytest.mark.parametrize("slug", [
    "cpc-btc-above-day-2026-12-24-40750", "cpceth-eth-updown-5m-2026-12-24-1045z", "aec-atp-a-b-2026-12-24",
    "cpc-btc-updown-5m-2026-12-24-1047z", "cpc-btc-updown-2h-2026-12-24-1000z", "cpc-btc-updown-1d-2026-12-23-2100z", ""])
def test_other_slugs_are_no_window(slug: str) -> None:
    assert parse(slug) is None


def test_a_day_holds_409_windows_back_to_back() -> None:
    day = between(utc("2026-12-22 22:00"), utc("2026-12-23 22:00"))
    assert {h: sum(w.horizon == h for w in day) for h in updown.HORIZONS} == {"5m": 288, "15m": 96, "1h": 24, "1d": 1}
    five = [w for w in day if w.horizon == "5m"]
    assert all(a.end == b.start for a, b in zip(five, five[1:]))


def test_between_takes_the_windows_that_overlap() -> None:
    t = utc("2026-12-24 10:49:30")
    now = {w.slug for w in between(t, t + 1)}
    assert now == {"cpc-btc-updown-5m-2026-12-24-1045z", "cpc-btc-updown-15m-2026-12-24-1045z",
                   "cpc-btc-updown-1h-2026-12-24-1000z", "cpc-btc-updown-1d-2026-12-23-2200z"}
    assert {w.slug for w in between(t, t + 60)} - now == {"cpc-btc-updown-5m-2026-12-24-1050z"}
    assert at("btc", "5m", utc("2026-12-24 10:50")).start == utc("2026-12-24 10:50")      # the end is the next's start


def test_the_title_is_in_new_york_time() -> None:
    w = parse("cpc-btc-updown-5m-2026-12-24-1755z")
    assert isinstance(w, Window) and w.title == "BTC Up or Down 5m, Dec 24 12:55 PM-1:00 PM"
