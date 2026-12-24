"""The crypto up/down markets: which windows exist, when each trades, and what its slug says.

A window is one market: "will Bitcoin be at or above its price at the start when the window ends?" YES is Up, NO is
Down. The price is the exchange's index (BRTI, CF Benchmarks): `assetPriceTerms` in the market's JSON holds the target
(`priceToBeat`) and, once settled, the final price (`settlementPrice`). A tie settles Up.

Windows follow the clock, so their slugs are worked out here and no market list has to be paged through:
  5m, 15m, 1h   back to back around the clock, starting on multiples of their length (UTC)
  1d            from 17:00 New York time to the next 17:00, so 21:00 UTC in summer and 22:00 in winter
A market slug is <prefix>-updown-<horizon>-<start, UTC>z, its event's slug the same without the bet type:
  cpc-btc-updown-5m-2026-12-24-1045z, btc-updown-5m-2026-12-24-1045z
A market trades only inside its window: of 7.4 million fills on three tape days (2026-10-20, 11-03, 12-23) none came
before the start or after the end. It is listed about a day ahead.

First on the exchange's tape: 15m and 1h on 2026-09-23, 1d by 10-13, 5m on 2026-10-22. ASSETS holds what the repo
follows; another coin is one line there (ether's slugs start with cpceth-eth).
"""
import re
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

CATEGORY = "crypto"                                  # the category's name wherever a sport's name goes
ASSETS = {"btc": "cpc-btc"}                          # asset -> how its market slugs start
LENGTHS = {"5m": 300, "15m": 900, "1h": 3600}         # seconds; 1d is a New York day (23 or 25 h at a clock change)
HORIZONS = (*LENGTHS, "1d")
PREFIXES = tuple(f"{p}-updown-" for p in ASSETS.values())
NEW_YORK = ZoneInfo("America/New_York")
DAY_STARTS = 17                                      # the hour in New York at which a 1d window starts and ends
_SLUG = re.compile(r"(\w+-\w+)-updown-(\w+)-(\d{4}-\d\d-\d\d-\d{4})z")
_ASSET = {prefix: asset for asset, prefix in ASSETS.items()}


@dataclass(frozen=True, order=True)
class Window:
    start: float          # unix seconds
    end: float
    asset: str            # "btc"
    horizon: str          # "5m", "15m", "1h", "1d"

    @property
    def event_slug(self) -> str:
        return f"{self.asset}-updown-{self.horizon}-{datetime.fromtimestamp(self.start, timezone.utc):%Y-%m-%d-%H%M}z"

    @property
    def slug(self) -> str:
        """The market's slug."""
        return ASSETS[self.asset] + self.event_slug.removeprefix(self.asset)

    @property
    def title(self) -> str:
        """As a person reads it: BTC Up or Down 5m, Dec 24 5:45 AM-5:50 AM (New York time)."""
        a, b = (datetime.fromtimestamp(t, NEW_YORK) for t in (self.start, self.end))
        return f"{self.asset.upper()} Up or Down {self.horizon}, {a:%b} {a.day} {_clock(a)}-{_clock(b)}"


def _clock(d: datetime) -> str:
    return f"{d.hour % 12 or 12}:{d:%M %p}"


def is_updown(slug: str) -> bool:
    return slug.startswith(PREFIXES)


def _new_york_day(t: float) -> tuple[float, float]:
    """The 17:00-to-17:00 New York day holding t."""
    d = datetime.fromtimestamp(t, NEW_YORK)
    start = d.replace(hour=DAY_STARTS, minute=0, second=0, microsecond=0, fold=0)
    if start > d:
        start -= timedelta(days=1)                   # wall-clock days: still 17:00 across a clock change
    return start.timestamp(), (start + timedelta(days=1)).timestamp()


def at(asset: str, horizon: str, t: float) -> Window:
    """The window trading at time t."""
    if horizon == "1d":
        return Window(*_new_york_day(t), asset, horizon)
    n = LENGTHS[horizon]
    start = float(t // n * n)
    return Window(start, start + n, asset, horizon)


def between(t0: float, t1: float, horizons: tuple[str, ...] = HORIZONS) -> list[Window]:
    """Every window of ASSETS that overlaps [t0, t1), by start."""
    out = []
    for asset in ASSETS:
        for h in horizons:
            w = at(asset, h, t0)
            while w.start < t1:
                out.append(w)
                w = at(asset, h, w.end)
    return sorted(out)


def parse(slug: str) -> Window | None:
    """The window of a market slug, None when it is not one of these markets."""
    m = _SLUG.fullmatch(slug)
    if m is None or m[1] not in _ASSET or m[2] not in HORIZONS:
        return None
    start = datetime.strptime(m[3], "%Y-%m-%d-%H%M").replace(tzinfo=timezone.utc).timestamp()
    w = at(_ASSET[m[1]], m[2], start)
    return w if w.start == start else None
