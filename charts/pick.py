"""Choosing markets to chart by sport, league, start date or slug (any of them), at random among the fits.

The market list (data/derived/markets.csv, about 260 MB) is read once into a small Parquet copy of the
columns needed here, data/derived/markets_lite.parquet, rebuilt whenever markets.csv is newer. Without
a slug the candidates are the markets that have minute history (the price-history index: match
winners); for the websocket source also only matches of the recorded sports that started after the
recorder did.

The Bitcoin up/down markets (sport "crypto", their length as the league: 5m, 15m, 1h, 1d) come from their own table of
windows and have their own data folder, data/updown (derive/updown.py): `root` gives the folder a market's data is in.
"""
import math
import os
import random
from dataclasses import dataclass
from datetime import datetime, timezone

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.csv as pacsv
import pyarrow.parquet as pq

from polymarket import updown
from runtime import ROOT

DATA = os.path.join(ROOT, "data")
COLUMNS = ["slug", "sport", "league", "game_start", "closed_at", "listed_at", "yes_team", "no_team", "result_yes"]
WS_FROM = datetime(2026, 10, 17, 10, tzinfo=timezone.utc).timestamp()   # the websocket recorder's first hour
WS_SPORTS = {"tennis", "table tennis", "esports", "efootball"}
MAX_CANDIDATES = 500     # enough to skip the ones without data


@dataclass(frozen=True)
class Market:
    slug: str
    sport: str
    league: str
    start: float          # scheduled start, unix seconds (0 if unknown)
    closed: float         # settlement time, unix seconds (0 if unknown)
    yes_name: str         # the long side: whom the YES price is for
    no_name: str
    result_yes: str       # the long side's settled price as listed: "1", "0", a fraction, or ""
    listed: float = 0.0   # when the market was listed, unix seconds (0 if unknown)
    title: str = ""       # what to call it, where "A vs B" does not do
    target: float = math.nan   # up/down markets: the price to beat, and the price at the end
    final: float = math.nan

    @property
    def window(self) -> bool:
        """An up/down market: it trades from `start` to `closed` and never outside."""
        return updown.is_updown(self.slug)


def ts(s: str) -> float:
    return datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp() if s else 0.0


def market_table(data: str = DATA) -> pa.Table:
    """The market list's needed columns, from the cache when it is current."""
    src, lite = os.path.join(data, "derived", "markets.csv"), os.path.join(data, "derived", "markets_lite.parquet")
    if (os.path.exists(lite) and os.path.getmtime(lite) >= os.path.getmtime(src)
            and set(COLUMNS) <= set(pq.read_schema(lite).names)):
        return pq.read_table(lite)
    t = pacsv.read_csv(src, convert_options=pacsv.ConvertOptions(
        include_columns=COLUMNS, column_types={c: pa.string() for c in COLUMNS}, strings_can_be_null=False))
    pq.write_table(t, lite + ".tmp")
    os.replace(lite + ".tmp", lite)
    return t


def root(slug: str, data: str = DATA) -> str:
    """The folder holding this market's raw/ and derived/ data."""
    return os.path.join(data, "updown") if updown.is_updown(slug) else data


def of_window(w: updown.Window, target: float = math.nan, final: float = math.nan, result: float = math.nan) -> Market:
    return Market(w.slug, updown.CATEGORY, w.horizon, w.start, w.end, "Up", "Down",
                  "" if math.isnan(result) else f"{result:g}", title=w.title, target=target, final=final)


def windows(league: str | None = None, date: str | None = None, slug: str | None = None, data: str = DATA,
            rng: random.Random | None = None) -> list[Market]:
    """The up/down windows that fit (league: the length, date: the start in UTC), shuffled. One given by its slug is
    found before it is settled too, then without its prices."""
    path = os.path.join(data, "updown", "derived", "windows.parquet")
    cols = ["slug", "horizon", "start", "target", "final", "result_yes"]
    t = pq.read_table(path, columns=cols).to_pandas() if os.path.exists(path) else None
    if slug:
        w = updown.parse(slug)
        if w is None:
            return []
        if t is None or not (t.slug == slug).any():
            return [of_window(w)]
        t = t[t.slug == slug]
    if t is None:
        return []
    if league:
        t = t[t.horizon == league.strip().lower()]
    if date:
        t = t[[datetime.fromtimestamp(s, timezone.utc).strftime("%Y-%m-%d").startswith(date) for s in t.start]]
    rows = [(w, r.target, r.final, r.result_yes) for r in t.itertuples() if (w := updown.parse(r.slug))]
    (rng or random).shuffle(rows)
    return [of_window(*r) for r in rows[:MAX_CANDIDATES]]


def with_history(data: str = DATA) -> set[str]:
    """Slugs whose minute history was fetched (latest status ok)."""
    t = pacsv.read_csv(os.path.join(data, "raw", "price_history", "index.csv"), convert_options=pacsv.ConvertOptions(
        include_columns=["slug", "status"], column_types={"slug": pa.string(), "status": pa.string()}))
    return set(t.filter(pc.equal(t["status"], "ok"))["slug"].to_pylist())


def norm_sport(s: str) -> str:
    return s.strip().lower().replace("-", " ").replace("_", " ")


def candidates(table: pa.Table, history: set[str], sport: str | None = None, league: str | None = None,
               date: str | None = None, slug: str | None = None, source: str = "minute",
               rng: random.Random | None = None) -> list[Market]:
    """The markets that fit, shuffled (a slug gives just that market, data or not)."""
    if slug:
        t = table.filter(pc.equal(table["slug"], slug))
    else:
        t = table.filter(pc.is_in(table["slug"], pa.array(sorted(history))))
        if sport:
            t = t.filter(pc.equal(t["sport"], norm_sport(sport)))
        if league:
            t = t.filter(pc.equal(pc.utf8_lower(t["league"]), league.strip().lower()))
        if date:
            t = t.filter(pc.starts_with(t["game_start"], date))
        if source == "ws":
            t = t.filter(pc.and_(pc.is_in(t["sport"], pa.array(sorted(WS_SPORTS))),
                                 pc.greater_equal(t["game_start"], datetime.fromtimestamp(WS_FROM, timezone.utc)
                                                  .strftime("%Y-%m-%dT%H:%M:%SZ"))))
    rows = t.to_pylist()
    (rng or random).shuffle(rows)
    return [Market(r["slug"], r["sport"], r["league"], ts(r["game_start"]), ts(r["closed_at"]),
                   r["yes_team"], r["no_team"], r["result_yes"], ts(r.get("listed_at", "")))
            for r in rows[:MAX_CANDIDATES]]
