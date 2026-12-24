"""The evening run's own checks."""
import io

import pandas as pd

from derive import daily, fills


def built(**matched: int) -> pd.DataFrame:
    """The table fills.build returns: 100 websocket fills a day, so many of them matched."""
    return pd.DataFrame({"day": [d[1:] for d in matched], "ws_fills": 100, "ws_matched": list(matched.values())})


def test_only_the_new_days_with_unmatched_fills_are_named():
    b = built(d20261219=100, d20261220=76, d20261221=90)
    assert daily.unmatched(b, ["20261219", "20261220"]) == [("20261220", 100, 24)]      # 12-21 was built before
    assert daily.unmatched(b, []) == [] and daily.unmatched(pd.DataFrame(), ["20261220"]) == []


def test_the_run_logs_a_warning(monkeypatch, capsys):
    monkeypatch.setattr(daily, "step", lambda name, fn: fn() if name.startswith("fills") else None)
    monkeypatch.setattr(fills, "todo", lambda: ["20261220", "20261221"])
    monkeypatch.setattr(fills, "build", lambda workers: built(d20261220=76, d20261221=100))
    daily.run_steps(3, io.StringIO())
    out = capsys.readouterr().out
    assert out.count("WARNING") == 1 and "WARNING fills 20261220: 24 of 100 websocket fills" in out
