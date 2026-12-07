"""The score feed's table-tennis lines as one row per point: the set, the points in it, and who won the point.

Scores: every table-tennis line of data/raw/scores/ (recorder/scores.py; `recv` is our arrival time). The score
string lists the sets in order: every set but the last is finished ("11-6"), the last item is the set in play
(its points so far), or, once the match is over (period "FT"), the final set. "9-11, 0-0" is set 1 lost 9-11 and
set 2 at 0-0; "9-10" with period S1 is set 1 at 9-10. Table tennis has no games, and its points are plain
counts (no 15/30/40/AD as in tennis). A set goes to 11, and from 10-10 it goes on until one side leads by 2
(12-10, 17-15; the feed has a set of 30-32). The parser does not apply that rule: a set ends when a row shows
the next set, so deuce points are ordinary point steps (19,344 point steps at 10-10 or later on 2026-11-17).

Sides: the first number of every pair is the YES player, and suffix _y is YES. Checked on 2026-11-17 against
the settlements (derive/results.py) on the 7,815 matches with a final score: the first number won the match
exactly when YES did in 99.5% to 100% of the matches of every series, and in 98.3% of the 479 matches (all
Czech Liga Pro) where YES is teams[1] of the event: the feed's order is not the event's `teams` order there.
(A first version flipped those matches on the assumption that the score follows `teams`; the check above
showed that was wrong and it was removed.) Unlike tennis, the feed gives no server for table tennis (no
servingTeamId in any line checked), so there are no serve columns. Czech Liga Pro's feed is sparse (about 10
updates a match against about 66 in Setka Cup and WTT): most of its steps are "other".

Consecutive lines with the same score and period are one row: the first arrival is its time. A line that does
not parse is dropped and counted in the build's `skipped`. On the 2026-10-19 to 11-17 files (592k lines) 5.5%
drop: pre-match 0-0 with no period or period NS/CAN, and the "LIVE" lines of WTT events (308 events), whose
score has no set structure ("5-6" could be sets or points, so no point can be placed).

Step from the previous row (who won the point, from YES's side):
  point  the set in play is the same and one side's points +1;
  set    the set number +1 and one side's set count +1 (won = that side); the new set may already show points;
  other  anything else: skipped points, corrections, a jump of more than one point; won_y is empty.
  end    the final score (period FT); won_y is empty, as in derive/tennis_scores.py.
lag = recv minus the exchange's eventState.updatedAt (how late we saw the change).
"""
import glob
import gzip
import json
import os
import re
from multiprocessing import Pool
from typing import NamedTuple

import numpy as np
import pandas as pd

from derive import data, score_lines

SPORT = "table-tennis"
COLUMNS = ["ev", "t", "lag", "score", "period", "set", "sets_y", "sets_n", "pts_y", "pts_n", "step", "won_y"]
IN_PLAY = re.compile(r"S(\d)")
FINAL = ("FT", "ENDED")      # the feed labels a finished match one way or the other (18 matches only ENDED)


class St(NamedTuple):
    """One parsed score line. The `_y` side is the first number of each pair: the YES player."""
    set: int        # the set in play (1-based); for a final score, the number of sets played
    sets_y: int     # sets won by the first number's side, finished sets only (the final set counts for a final score)
    sets_n: int
    pts_y: int      # points in the set in play (0 for a final score)
    pts_n: int
    final: bool


def score_file(path: str) -> tuple[list[tuple], list[tuple]]:
    """Table-tennis lines of one score hour file: states, and first-seen events with their teams."""
    rows: list[tuple] = []
    events: list[tuple] = []
    try:
        for line in gzip.open(path, "rt"):
            if '"table-tennis"' not in line:
                continue
            try:
                d = json.loads(line)
            except ValueError:
                continue
            if d.get("sport") != SPORT:
                continue
            s = d
            if d["kind"] == "new":
                s = d["event"]
                teams = s.get("teams") or []
                if len(teams) == 2:
                    events.append((s["slug"], str(teams[0]["id"]), str(teams[1]["id"]), teams[0]["name"],
                                   teams[1]["name"], s.get("seriesSlug"), s.get("startTime")))
            es = s.get("eventState") or {}
            rows.append((s["slug"], d["recv"], es.get("updatedAt"), s.get("score"), s.get("period") or "",
                         bool(s.get("ended"))))
    except EOFError:
        pass
    return rows, events


def parse(score: object, period: str) -> St | None:
    """The state of one score line, or None when it does not parse or its period contradicts its sets."""
    if not isinstance(score, str) or not score:
        return None
    try:
        items = [tuple(map(int, s.strip().split("-"))) for s in score.split(",")]
    except ValueError:
        return None
    if any(len(x) != 2 for x in items):
        return None
    done, (cy, cn) = items[:-1], items[-1]
    sy = sum(a > b for a, b in done)
    sn = sum(b > a for a, b in done)
    if period in FINAL:
        return St(len(items), sy + (cy > cn), sn + (cn > cy), 0, 0, True)
    if period == "LIVE":
        return St(1, 0, 0, 0, 0, False) if items == [(0, 0)] else None
    m = IN_PLAY.fullmatch(period)
    if m is None or int(m.group(1)) != len(items):
        return None
    return St(len(items), sy, sn, cy, cn, False)


def step(p: St, c: St) -> tuple[str, float]:
    """(kind, won_y) for the move from parsed state p to c."""
    if c.final:
        return "end", np.nan
    if c.set == p.set:
        if (c.sets_y, c.sets_n) != (p.sets_y, p.sets_n):
            return "other", np.nan          # an earlier set's score was rewritten: a correction, not a point
        d = (c.pts_y - p.pts_y, c.pts_n - p.pts_n)
        if d == (1, 0):
            return "point", 1.0
        if d == (0, 1):
            return "point", 0.0
        return "other", np.nan
    if c.set == p.set + 1:
        # The feed's first row of a new set can already carry points (it missed the ones before), so the
        # set count alone decides this step.
        d = (c.sets_y - p.sets_y, c.sets_n - p.sets_n)
        if d in ((1, 0), (0, 1)):
            return "set", float(d[0])
    return "other", np.nan


def iso(s: object) -> float:
    try:
        return pd.Timestamp(s).timestamp()
    except (TypeError, ValueError):
        return np.nan


def build_scores(workers: int = 3) -> tuple[pd.DataFrame, pd.DataFrame, int]:
    """(one row per table-tennis score change, one row per event with its listed players, lines skipped), from the
    score feed's lines as derive/score_lines keeps them (score_file's rows, read once per raw file); the loop runs on
    plain arrays with parse memoised per score text, as in derive/tennis_scores.py."""
    li = score_lines.lines((SPORT,), columns=["new", "slug", "recv", "upd", "score", "period", "ended", "teams2",
                                              "team0_id", "team1_id", "team0", "team1", "series", "start"],
                           workers=workers)
    li = li[li.slug.notna()]
    e = li[li.new & li.teams2]
    # the event's two listed players in its `teams` order, which is not always YES first (see Sides above)
    ev = pd.DataFrame({"ev": e.slug.to_numpy(object), "team0_id": e.team0_id.to_numpy(object),
                       "team1_id": e.team1_id.to_numpy(object), "team0": e.team0.to_numpy(object),
                       "team1": e.team1.to_numpy(object), "series": e.series.to_numpy(object),
                       "start": e.start.to_numpy(object)}).drop_duplicates("ev")
    li = li.sort_values(["slug", "recv"], kind="stable")
    evs = li.slug.to_numpy(object)
    recv = li.recv.to_numpy(float).tolist()
    score, period = li.score.to_numpy(object).tolist(), li.period.to_numpy(object).tolist()
    cut = (np.flatnonzero(evs[1:] != evs[:-1]) + 1).tolist() if len(evs) else []
    memo: dict[tuple, St | None] = {}
    out: list[list] = []
    at: list[int] = []                      # the line of each row, for its lag
    skipped = 0
    nan = np.nan
    for a, b in zip([0] + cut, cut + [len(evs)]):
        k = evs[a]
        prev: St | None = None
        last: tuple | None = None
        for i in range(a, b):
            key = (score[i], period[i])
            if key == last:
                continue
            c = (memo[key] if key in memo else memo.setdefault(key, parse(*key))) if isinstance(key[0], str) else None
            if c is None:
                skipped += 1
                continue
            last = key
            kind, won = ("start", nan) if prev is None else step(prev, c)
            out.append([k, recv[i], nan, score[i], period[i], c.set, c.sets_y, c.sets_n, c.pts_y, c.pts_n, kind, won])
            at.append(i)
            prev = c
            if c.final:
                break
    df = pd.DataFrame(out, columns=COLUMNS)
    if len(df):
        df["lag"] = df.t.to_numpy(float) - score_lines.iso_seconds(li.upd.to_numpy(object)[at])
    return df, ev, skipped
