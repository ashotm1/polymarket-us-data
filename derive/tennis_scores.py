"""The score feed's tennis lines as one row per score change: sets, games, points, who won the point, who
served.

Scores: every tennis line of data/raw/scores/ (recorder/scores.py; `recv` is our arrival time). The score
string follows the event's team order, and in tennis the YES side is teams[0] in every market (checked
against markets.csv yes_team, which comes from marketSides long), so the first number of every pair is YES.
Consecutive lines with the same score and period are one row: the first arrival is its time, the last
server seen is who serves the next point (the feed sometimes sends the server change separately).

Parsing "sets..., games:points": completed sets give sets won (a "(7-4)" tiebreak note is dropped); points
0/15/30/40/AD are 0..4; in a set tiebreak (period TBn, games 6-6) and a match tiebreak (period TBn with
other games, where the feed counts the points in the games too, e.g. "4-4:4-4") the points are plain
counts, and a match tiebreak's games are set to 0-0. A final score has no ":" and is kept as step "end".

Step from the previous row (who won the point, from YES's side):
  point  one side's points +1, or AD-40 -> 40-40 (the side without AD won);
  game   games +1 for one side, points back to 0-0 (the game's last point);
  set    set number +1 with games and points 0-0 (the set's last point);
  other  anything else: skipped points, corrections, suspensions; won_y is empty.
serve_y is the server shown on the previous row, i.e. who served the point that just ended; hold is set on
game rows and on set rows ended by a game (not a tiebreak). lag = recv minus the exchange's
eventState.updatedAt (how late we saw the change).
"""
import glob
import gzip
import json
import os
import re
from multiprocessing import Pool

import numpy as np
import pandas as pd

from derive import data

PTS = {"0": 0, "15": 1, "30": 2, "40": 3, "AD": 4, "A": 4}
NOTE = re.compile(r"\(.*?\)")
COLUMNS = ["ev", "t", "lag", "score", "period", "set", "sets_y", "sets_n", "games_y", "games_n", "pts_y",
           "pts_n", "tb", "step", "won_y", "serve_y", "hold", "next_serve_y"]


def score_file(path):
    """Tennis lines of one score hour file: states and first-seen events."""
    rows, events = [], []
    try:
        for line in gzip.open(path, "rt"):
            if '"tennis"' not in line:
                continue
            try:
                d = json.loads(line)
            except ValueError:
                continue
            if d.get("sport") != "tennis":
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
                         bool(s.get("ended")), str((es.get("tennisState") or {}).get("servingTeamId"))))
    except EOFError:
        pass
    return rows, events


def parse(score, period):
    """(set, sets_y, sets_n, games_y, games_n, pts_y, pts_n, tb, final) or None.
    tb: 0 a game, 1 a set tiebreak, 2 a match tiebreak."""
    if not isinstance(score, str) or not score:
        return None
    try:
        head, colon, pts = score.partition(":")
        sets = [tuple(map(int, NOTE.sub("", s).strip().split("-"))) for s in head.split(",")]
        sy = sum(a > b for a, b in sets[:-1])
        sn = sum(b > a for a, b in sets[:-1])
        gy, gn = sets[-1]
        if not colon:
            if period != "FT":
                return None
            return (len(sets), sy + (gy > gn), sn + (gn > gy), 0, 0, 0, 0, 0, True)
        a, b = pts.split("-")
        tbp = period.startswith("TB")
        if tbp or (gy, gn) == (6, 6) or max(gy, gn) >= 8:
            py, pn = int(a), int(b)
            if (gy, gn) == (6, 6):
                tb = 1
            else:
                tb, py, pn, gy, gn = 2, gy, gn, 0, 0
        else:
            py, pn, tb = PTS[a], PTS[b], 0
        return (len(sets), sy, sn, gy, gn, py, pn, tb, False)
    except (KeyError, ValueError):
        return None


def step(p, c):
    """(kind, won_y) for the move from parsed state p to c."""
    if c[8]:
        return "end", np.nan
    if c[0] == p[0] and c[3:5] == p[3:5]:
        d = (c[5] - p[5], c[6] - p[6])
        if d == (1, 0):
            return "point", 1.0
        if d == (0, 1):
            return "point", 0.0
        if p[7] == 0 and c[7] == 0 and c[5:7] == (3, 3):
            if p[5:7] == (4, 3):
                return "point", 0.0
            if p[5:7] == (3, 4):
                return "point", 1.0
        return "other", np.nan
    if c[0] == p[0] and c[5:7] == (0, 0):
        d = (c[3] - p[3], c[4] - p[4])
        if d in ((1, 0), (0, 1)):
            return "game", float(d[0])
    if c[0] == p[0] + 1 and c[3:7] == (0, 0, 0, 0):
        d = (c[1] - p[1], c[2] - p[2])
        if d in ((1, 0), (0, 1)):
            return "set", float(d[0])
    return "other", np.nan


def iso(s):
    try:
        return pd.Timestamp(s).timestamp()
    except (TypeError, ValueError):
        return np.nan


def build_scores(workers=8):
    """(one row per tennis score change, one row per event with its team ids and names)."""
    files = sorted(glob.glob(os.path.join(data("raw", "scores"), "2026-*", "*.jsonl.gz")))
    with Pool(workers) as pool:
        res = pool.map(score_file, files)
    st = pd.DataFrame([r for a, _ in res for r in a], columns=["ev", "recv", "upd", "score", "period", "ended", "server"])
    ev = pd.DataFrame([e for _, b in res for e in b], columns=["ev", "id_y", "id_n", "yes", "no", "series", "start"])
    ev = ev.drop_duplicates("ev")
    st = st.sort_values(["ev", "recv"], kind="stable")
    ids = dict(zip(ev.ev, zip(ev.id_y, ev.id_n)))
    out: list[list] = []
    for k, g in st.groupby("ev", sort=False):
        if k not in ids:
            continue
        idy, idn = ids[k]
        prev, last = None, None
        for r in g.itertuples(index=False):
            key = (r.score, r.period)
            srv = 1.0 if r.server == idy else 0.0 if r.server == idn else np.nan
            if key == last:
                if out and out[-1][0] == k:
                    out[-1][-1] = srv if not np.isnan(srv) else out[-1][-1]
                continue
            c = parse(r.score, r.period)
            if c is None:
                continue
            last = key
            kind, won = ("start", np.nan) if prev is None else step(prev, c)
            serve = out[-1][-1] if out and out[-1][0] == k and prev is not None else np.nan
            hold = np.nan
            if kind == "game" or (kind == "set" and prev is not None and prev[7] == 0):
                hold = float(won == serve) if not np.isnan(serve) else np.nan
            out.append([k, r.recv, r.recv - iso(r.upd), r.score, r.period, *c[:8], kind, won, serve, hold, srv])
            prev = c
            if c[8]:
                break
    return pd.DataFrame(out, columns=COLUMNS), ev
