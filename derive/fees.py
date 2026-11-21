"""The taker fee coefficient θ by sport and date: fee per contract = θ·p·(1 − p), paid by takers only.

The exchange sets θ per market, but its API shows each market's value on the day it is read, rewriting
old markets too (in November it shows 0.095 for October markets that a 10-24 download recorded as 0.0695),
so a market's θ when it traded cannot be read back later. This schedule holds the values actually charged,
measured from the account's own taker fills (fee / Σ p(1 − p)·q per order):

  tennis        0.0695 until 2026-11-06 08:00 UTC, 0.095 from 2026-11-07 06:00 UTC
  table tennis  0.0695 until 2026-10-04, 0.10 from 2026-10-08, 0.095 from 2026-11-07 06:00 UTC
  esports       as tennis (no fills of our own; the API showed esports at the tennis value both times)

Before October the schedule is not dated: the first period is open-ended, so fee_at returns 0.0695 there,
and that value is not known to hold for those months.

Between two values the change time is known only to the gap between the last fill at the old value and the
first at the new one; fee_at returns NaN there, so a caller drops those moments or chooses on purpose.
derive/market_info.py reads every new match winner's θ within a day of its close, and derive/daily.py warns
when that differs from this schedule, which then needs a new line.
"""
import math

import pandas as pd

UTC = "UTC"
# (sport, from, until, θ): from inclusive, until exclusive, None = open-ended
SCHEDULE = [
    ("tennis", None, "2026-11-06 08:00", 0.0695),
    ("tennis", "2026-11-07 06:00", None, 0.095),
    ("table tennis", None, "2026-10-04 00:00", 0.0695),
    ("table tennis", "2026-10-08 00:00", "2026-11-06 08:00", 0.10),
    ("table tennis", "2026-11-07 06:00", None, 0.095),
    ("esports", None, "2026-11-06 08:00", 0.0695),
    ("esports", "2026-11-07 06:00", None, 0.095),
]
ALIASES = {"table-tennis": "table tennis"}


def _ts(s):
    return pd.Timestamp(s, tz=UTC).timestamp() if s else None


_ROWS = [(sport, _ts(a), _ts(b), theta) for sport, a, b, theta in SCHEDULE]


def fee_at(sport: str, t: float) -> float:
    """θ charged to a taker in this sport at time t (UTC seconds); NaN for an unknown sport or a time inside
    a change gap."""
    sport = ALIASES.get(sport, sport)
    for s, a, b, theta in _ROWS:
        if s == sport and (a is None or t >= a) and (b is None or t < b):
            return theta
    return math.nan


def current(sport: str) -> float:
    """The schedule's open-ended (latest) value for a sport, NaN if none."""
    sport = ALIASES.get(sport, sport)
    for s, _a, b, theta in _ROWS:
        if s == sport and b is None:
            return theta
    return math.nan
