"""Parsing the score feed's tennis strings and the step between two scores."""
import math

from derive.tennis_scores import parse, step


def test_parse_game_points_and_sets() -> None:
    # second set, YES won the first, 3-2 in games, 30-40 in the game
    assert parse("6-4, 3-2:30-40", "S2") == (2, 1, 0, 3, 2, 2, 3, 0, False)
    assert parse("6-4, 3-2:AD-40", "S2") == (2, 1, 0, 3, 2, 4, 3, 0, False)


def test_parse_tiebreaks_and_final() -> None:
    assert parse("6-6:5-3", "TB1") == (1, 0, 0, 6, 6, 5, 3, 1, False)               # set tiebreak: plain counts
    assert parse("6-4, 4-6, 4-4:4-4", "TB3") == (3, 1, 1, 0, 0, 4, 4, 2, False)     # match tiebreak: games 0-0
    assert parse("7-6(7-4), 6-3", "FT") == (2, 2, 0, 0, 0, 0, 0, 0, True)
    assert parse("6-3", "S2") is None                                               # no points and not final
    assert parse("", "S1") is None and parse(None, "S1") is None


def test_step_kinds() -> None:
    a = parse("1-1:30-15", "S1")
    assert step(a, parse("1-1:40-15", "S1")) == ("point", 1.0)
    assert step(a, parse("1-1:30-30", "S1")) == ("point", 0.0)
    assert step(parse("1-1:AD-40", "S1"), parse("1-1:40-40", "S1")) == ("point", 0.0)
    assert step(parse("1-1:40-15", "S1"), parse("2-1:0-0", "S1")) == ("game", 1.0)
    assert step(parse("5-4:40-15", "S1"), parse("6-4, 0-0:0-0", "S2")) == ("set", 1.0)
    kind, won = step(a, parse("3-1:0-0", "S1"))                                     # skipped games
    assert kind == "other" and math.isnan(won)
    kind, won = step(a, parse("6-4, 6-2", "FT"))
    assert kind == "end" and math.isnan(won)
