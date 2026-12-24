"""The taker fee coefficient θ by sport and date: fee per contract = θ·p·(1 − p), paid by takers only.

The exchange sets θ per market, but its API shows each market's value on the day it is read, rewriting
old markets too (in November it shows 0.095 for October markets that a 10-24 download recorded as 0.0695),
so a market's θ when it traded cannot be read back later. This schedule holds the values actually charged,
measured from the account's own taker fills (fee / Σ p(1 − p)·q per order):

  tennis        0.0695 until 2026-11-06 08:00 UTC, 0.095 from 2026-11-07 06:00 UTC
  table tennis  0.0695 until 2026-10-04, 0.10 from 2026-10-08, 0.095 from 2026-11-07 06:00 UTC
  esports       as tennis (no fills of our own then; the API showed esports at the tennis value both times)
  crypto        as tennis (Bitcoin up/down, own taker orders from 2026-10-16 to 12-21)
  every sport   0.0695 from 2026-11-22 06:00 UTC (the last fill at 0.095: 2026-11-21 06:00)

Since 2026-11-21 the exchange sets θ per account, not per market (docs.polymarket.us/fees): 0.11 falling to 0.0695 with
trailing 30-day taker volume, and 0.0695 for API traders at any volume, who also get 70% of their taker fees back the
next day, through 2026-12-31. The schedule holds the API traders' θ. fee_at is the θ charged, before the rebate;
net_fee_at takes the rebate off. The API's market field shows the lowest tier's θ (POSTED), not the one charged.

Before October the schedule is not dated: the first period is open-ended, so fee_at returns 0.0695 there,
and that value is not known to hold for those months.

Between two values the change time is known only to the gap between the last fill at the old value and the
first at the new one; fee_at returns NaN there, so a caller drops those moments or chooses on purpose.
derive/market_info.py reads every new match winner's θ within a day of its close, and derive/daily.py warns when that
differs from POSTED: the exchange changed its rates, so read its fee page, check the account's own fills, and update this
file. A change to the API traders' rate or rebate alone does not show there; the rebate's end date does need a check.
"""
import math

import pandas as pd

UTC = "UTC"
# (sport, from, until, θ): from inclusive, until exclusive, None = open-ended
SCHEDULE = [
    ("tennis", None, "2026-11-06 08:00", 0.0695),
    ("tennis", "2026-11-07 06:00", "2026-11-21 06:01", 0.095),
    ("tennis", "2026-11-22 06:00", None, 0.0695),
    ("table tennis", None, "2026-10-04 00:00", 0.0695),
    ("table tennis", "2026-10-08 00:00", "2026-11-06 08:00", 0.10),
    ("table tennis", "2026-11-07 06:00", "2026-11-21 06:01", 0.095),
    ("table tennis", "2026-11-22 06:00", None, 0.0695),
    ("esports", None, "2026-11-06 08:00", 0.0695),
    ("esports", "2026-11-07 06:00", "2026-11-21 06:01", 0.095),
    ("esports", "2026-11-22 06:00", None, 0.0695),
    ("crypto", None, "2026-11-06 08:00", 0.0695),
    ("crypto", "2026-11-07 06:00", "2026-11-21 06:01", 0.095),
    ("crypto", "2026-11-22 06:00", None, 0.0695),
]
# (from, until, share of the taker fee paid back): 00:01 on 11-21 to the end of 12-31, New York time
REBATES = [("2026-11-21 05:01", "2027-01-01 05:00", 0.70)]
POSTED = 0.11       # the θ the API shows for every market since about 2026-11-25: the lowest volume tier's
ALIASES = {"table-tennis": "table tennis"}


def _ts(s):
    return pd.Timestamp(s, tz=UTC).timestamp() if s else None


_ROWS = [(sport, _ts(a), _ts(b), theta) for sport, a, b, theta in SCHEDULE]
_REBATES = [(_ts(a), _ts(b), share) for a, b, share in REBATES]


def fee_at(sport: str, t: float) -> float:
    """θ charged to a taker in this sport at time t (UTC seconds); NaN for an unknown sport or a time inside
    a change gap."""
    sport = ALIASES.get(sport, sport)
    for s, a, b, theta in _ROWS:
        if s == sport and (a is None or t >= a) and (b is None or t < b):
            return theta
    return math.nan


def net_fee_at(sport: str, t: float) -> float:
    """fee_at less the taker rebate in force at t: what an API trader's taker fee comes to once the rebate is paid."""
    share = next((r for a, b, r in _REBATES if a <= t < b), 0.0)
    return fee_at(sport, t) * (1 - share)


def current(sport: str) -> float:
    """The schedule's open-ended (latest) value for a sport, NaN if none."""
    sport = ALIASES.get(sport, sport)
    for s, _a, b, theta in _ROWS:
        if s == sport and b is None:
            return theta
    return math.nan
