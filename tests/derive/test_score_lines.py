"""derive.score_lines on small made-up raw score files: the lines it keeps are the ones each raw reader took, a day is
read again only when its files change, and the parsers build the same rows from it (a short tennis and table-tennis
match)."""
import gzip
import json
import math
import os

import numpy as np
import pandas as pd
import pytest

from derive import score_lines as sl
from derive import table_tennis_scores as tts
from derive import tennis_scores as ts

T0 = pd.Timestamp("2026-12-01T10:00:00Z").timestamp()


def event(slug, sport, score, period, server=None, teams=True, live=True, ended=False):
    """A "new" line: the event with its teams and state."""
    ev = {"slug": slug, "sport": sport, "score": score, "period": period, "live": live, "ended": ended,
          "seriesSlug": "s1", "startTime": "2026-12-01T10:00:00Z",
          "eventState": {"updatedAt": None, "tennisState": {"servingTeamId": server}}}
    if teams:
        ev["teams"] = [{"id": 11, "name": "Yes Player"}, {"id": 22, "name": "No Player"}]
    return {"kind": "new", "sport": sport, "event": ev}


def change(slug, sport, score, period, upd, server=None, ended=False):
    return {"kind": "change", "sport": sport, "slug": slug, "score": score, "period": period, "live": not ended,
            "ended": ended, "eventState": {"updatedAt": upd, "tennisState": {"servingTeamId": server}}}


def write(root, day, hour, lines, cut=False):
    path = os.path.join(root, day, f"{hour:02d}.jsonl.gz")
    os.makedirs(os.path.dirname(path), exist_ok=True)
    body = "".join(x if isinstance(x, str) else json.dumps(x) + "\n" for x in lines).encode()
    data = gzip.compress(body)
    with open(path, "wb") as fh:
        fh.write(data[:-12] if cut else data)        # cut: the gzip stream not finished (the hour being written)
    return path


def stamped(lines, start=0.0):
    out = []
    for i, x in enumerate(lines):
        if isinstance(x, dict):
            x = dict(x, recv=T0 + start + i)
        out.append(x)
    return out


@pytest.fixture
def raw(tmp_path, monkeypatch):
    root = str(tmp_path / "scores")
    monkeypatch.setattr(sl, "RAW", root)
    monkeypatch.setattr(sl, "OUT", str(tmp_path / "score_lines"))
    a, b = "atp-aaa-bbb-2026-12-01", "tt-ccc-ddd-2026-12-01"
    write(root, "2026-12-01", 10, stamped([
        event(a, "tennis", "0-0:0-0", "S1", server="11"),
        change(a, "tennis", "0-0:15-0", "S1", "2026-12-01T10:00:01.500000Z", server="11"),
        change(a, "tennis", "0-0:15-0", "S1", "2026-12-01T10:00:01.500000Z", server="22"),   # the server alone
        change(a, "tennis", "0-0:30-0", "S1", "2026-12-01T10:00:02Z", server="22"),
        "{not json\n",
        {"kind": "change", "sport": "soccer", "slug": "x", "score": "1-0", "recv": T0},          # untracked sport
        event(b, "table-tennis", "0-0", "S1", teams=False),
        event(b, "table-tennis", "0-0", "S1"),
        change(b, "table-tennis", "1-0", "S1", "2026-12-01T10:00:03.250000Z"),
        change(b, "table-tennis", "1-0", "S1", "2026-12-01T10:00:03.250000Z"),                 # a repeat
        change(b, "table-tennis", "x-0", "S1", None),                                          # does not parse
        change(b, "table-tennis", "11-0, 0-0", "S2", "2026-12-01T10:00:09Z"),
        change("lol-e-f-2026-12-01", "esports", "1-0", "", "2026-12-01T10:00:04Z"),
    ]))
    write(root, "2026-12-01", 11, stamped([
        change(a, "tennis", "1-0:0-0", "S1", "2026-12-01T11:00:00Z", server="22"),
        change(a, "tennis", "6-0, 6-0", "FT", "2026-12-01T11:30:00Z", ended=True),
    ], 3600))
    return root, a, b


def test_lines_are_the_raw_readers_lines(raw) -> None:
    root, a, b = raw
    # an hour still being written: its gzip stream unfinished
    write(root, "2026-12-01", 12, stamped([change(a, "tennis", "6-0, 1-0:0-0", "S2", None)] * 50, 7200), cut=True)
    files = sorted(os.path.join(root, "2026-12-01", f) for f in os.listdir(os.path.join(root, "2026-12-01")))
    li = sl.lines(sl.SPORTS)
    assert "soccer" not in set(li.sport) and (li.sport == "esports").sum() == 1
    t_rows = [r for f in files for r in ts.score_file(f)[0]]
    got = sl.lines(("tennis",), columns=["slug", "recv", "upd", "score", "period", "ended", "server"])
    assert [tuple(None if (isinstance(v, float) and math.isnan(v)) else v for v in r)
            for r in got.itertuples(index=False)] == t_rows
    tt_ev = [e for f in files for e in tts.score_file(f)[1]]
    e = sl.lines(("table-tennis",))
    e = e[e.new & e.teams2]
    assert list(zip(e.slug, e.team0_id, e.team1_id, e.team0, e.team1, e.series, e.start)) == tt_ev


def test_a_day_is_read_again_only_when_its_files_change(raw, monkeypatch) -> None:
    root, a, b = raw
    sl.update(workers=1)
    path = sl.day_path("2026-12-01")
    mtime = os.path.getmtime(path)
    sl.update(workers=1)
    assert os.path.getmtime(path) == mtime
    write(root, "2026-12-01", 11, stamped([change(a, "tennis", "1-0:0-0", "S1", None, server="22"),
                                            change(a, "tennis", "2-0:0-0", "S1", None, server="11")], 3600))
    assert len(sl.lines(("tennis",))) == 6 and os.path.getmtime(path) != mtime     # 4 at 10:00, 2 at 11:00
    monkeypatch.setattr(sl, "FORMAT", sl.FORMAT + 1)                         # other code: every day again
    before = os.path.getmtime(path)
    sl.update(workers=1)
    assert os.path.getmtime(path) != before
    os.remove(os.path.join(root, "2026-12-01", "10.jsonl.gz"))
    os.remove(os.path.join(root, "2026-12-01", "11.jsonl.gz"))
    os.rmdir(os.path.join(root, "2026-12-01"))
    assert sl.update(workers=1) == [] and not os.path.exists(path)          # its folder is gone: so is its file


def test_parsers_build_their_rows_from_the_lines(raw) -> None:
    root, a, b = raw
    st, ev = ts.build_scores(workers=1)
    assert ev.ev.tolist() == [a] and (ev.id_y.iloc[0], ev.id_n.iloc[0]) == ("11", "22")
    assert st.score.tolist() == ["0-0:0-0", "0-0:15-0", "0-0:30-0", "1-0:0-0", "6-0, 6-0"]
    assert st.step.tolist() == ["start", "point", "point", "game", "end"] and st.won_y.tolist()[1:4] == [1.0] * 3
    assert st.next_serve_y.tolist()[:4] == [1.0, 0.0, 0.0, 0.0]               # the server change on its own line
    assert st.serve_y.tolist()[1:] == [1.0, 0.0, 0.0, 0.0]
    assert st.hold.iloc[3] == 0.0                                            # NO served the game YES won: a break
    assert math.isnan(st.lag.iloc[0]) and st.lag.iloc[1] == pytest.approx(1 - 1.5)
    tt, tev, skipped = tts.build_scores(workers=1)
    assert tev.ev.tolist() == [b] and tev.team0.tolist() == ["Yes Player"]
    assert tt.score.tolist() == ["0-0", "1-0", "11-0, 0-0"] and skipped == 1
    assert tt.step.tolist() == ["start", "point", "set"]


def test_iso_seconds_is_pandas_timestamp() -> None:
    vals = ["2026-12-01T10:00:01.500000Z", "2026-12-01T10:00:01Z", "2026-12-01T10:00:01.123456789Z",
            "2026-12-01T10:00:01+02:00", "2026-12-01 10:00:01", None, "not a time", "2026-12-01T10:00:01.12Z"]
    got = sl.iso_seconds(vals)
    want = np.array([sl.iso_one(v) for v in vals])
    assert np.array_equal(got, want, equal_nan=True)
    assert pd.isna(got[5]) and pd.isna(got[6])
