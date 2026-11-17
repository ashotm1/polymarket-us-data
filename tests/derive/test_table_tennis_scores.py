"""The table-tennis score parser: the score string's sets and points, and the step between two rows."""
import math
import os

import pandas as pd
import pytest

from derive import data
from derive.table_tennis_scores import St, parse, step


def test_in_play_sets_and_points() -> None:
    assert parse("9-10", "S1") == St(1, 0, 0, 9, 10, False)
    assert parse("9-11, 0-0", "S2") == St(2, 0, 1, 0, 0, False)
    assert parse("9-11, 11-6, 12-10, 0-0", "S4") == St(4, 2, 1, 0, 0, False)


def test_final_score_counts_the_last_set() -> None:
    assert parse("11-6, 11-9, 11-6", "FT") == St(3, 3, 0, 0, 0, True)
    assert parse("9-11, 2-11, 19-17, 7-11", "FT") == St(4, 1, 3, 0, 0, True)
    assert parse("9-11, 11-6, 12-10, 4-11, 6-11", "FT") == St(5, 2, 3, 0, 0, True)


def test_ended_is_a_final_score_like_ft() -> None:
    assert parse("11-2, 13-11, 11-5", "ENDED") == St(3, 3, 0, 0, 0, True)


def test_cancelled_and_not_started_do_not_parse() -> None:
    assert parse("0-0", "CAN") is None
    assert parse(None, "NS") is None
    assert parse("0-0", "") is None


def test_period_must_match_the_set_count() -> None:
    assert parse("9-11, 0-0", "S1") is None
    assert parse("9-10", "S2") is None


def test_live_before_the_first_point() -> None:
    assert parse("0-0", "LIVE") == St(1, 0, 0, 0, 0, False)
    assert parse("3-0", "LIVE") is None


def test_bad_input() -> None:
    assert parse(None, "S1") is None
    assert parse("", "S1") is None
    assert parse("9-x", "S1") is None
    assert parse("9-10-2", "S1") is None


def test_point_steps() -> None:
    assert step(parse("9-10", "S1"), parse("10-10", "S1")) == ("point", 1.0)
    assert step(parse("9-10", "S1"), parse("9-11", "S1")) == ("point", 0.0)


def test_set_steps_name_the_winner() -> None:
    assert step(parse("9-10", "S1"), parse("9-11, 0-0", "S2")) == ("set", 0.0)   # teams[n] took set 1
    assert step(parse("10-9", "S1"), parse("11-9, 0-0", "S2")) == ("set", 1.0)   # teams[0] took set 1


def test_deuce_points_and_a_set_won_12_10() -> None:
    assert step(parse("10-10", "S1"), parse("11-10", "S1")) == ("point", 1.0)    # past 11: no set end yet
    assert step(parse("11-10", "S1"), parse("11-11", "S1")) == ("point", 0.0)
    assert step(parse("12-11", "S1"), parse("13-11, 0-0", "S2")) == ("set", 1.0)
    assert parse("13-11, 30-32, 0-0", "S3") == St(3, 1, 1, 0, 0, False)          # long deuce sets count as sets


def test_set_step_when_the_new_set_already_has_points() -> None:
    # 9-9 in set 1, then the feed's first set-2 row is "10-12, 1-2": set 1 went to teams[n], points missed
    assert step(parse("9-9", "S1"), parse("10-12, 1-2", "S2")) == ("set", 0.0)


def test_a_rewritten_earlier_set_is_not_a_point() -> None:
    # same set, points +1 for teams[0], but set 1's result flipped (the feed rewrote it): a correction
    assert step(parse("10-12, 1-2", "S2"), parse("12-10, 2-2", "S2"))[0] == "other"


def test_jumps_and_repeats_are_other() -> None:
    kind, won = step(parse("9-10", "S1"), parse("11-10", "S1"))                  # two points at once
    assert kind == "other" and math.isnan(won)
    assert step(parse("9-10", "S1"), parse("9-10", "S1"))[0] == "other"


def test_final_is_end() -> None:
    kind, won = step(parse("10-9", "S3"), parse("11-6, 11-9, 11-6", "FT"))
    assert kind == "end" and math.isnan(won)


MOMENTS = data("derived", "market_stats", "moments_table-tennis.parquet")
RESULTS = data("derived", "results.parquet")


@pytest.mark.skipif(not (os.path.exists(MOMENTS) and os.path.exists(RESULTS)), reason="no built table-tennis moments")
def test_built_moments_first_number_is_the_yes_player() -> None:
    """The feed's first number is YES, also where YES is the event's second team (Czech Liga Pro): the side that
    won more sets at the end row is the side that settled YES. The check that caught a wrong flip (2026-11-17)."""
    m = pd.read_parquet(MOMENTS, columns=["slug", "step", "sets_y", "sets_n", "league"])
    end = m[(m.step == "end") & (m.sets_y != m.sets_n)]
    res = pd.read_parquet(RESULTS, columns=["slug", "result_yes"]).drop_duplicates("slug", keep="last")
    end = end.merge(res, on="slug")
    end = end[end.result_yes.isin([0, 1])]
    assert len(end) > 1000
    agree = (end.sets_y > end.sets_n).astype(int) == end.result_yes
    assert agree.mean() > 0.99
    czech = end.league == "czechligapro"
    assert czech.sum() > 100 and agree[czech].mean() > 0.97   # the league where YES is teams[1] about half the time
