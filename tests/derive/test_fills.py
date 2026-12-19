"""derive.fills: the exact join, the taker side and the routes on made-up fills, and a built day where data/
exists."""
import glob
import os

import numpy as np
import pandas as pd
import pytest

from derive import data
from orderbook.files import uptime
from derive.fills import WS_TRADES, fills_table, label, read_ws, span

NO_GAPS = uptime(np.zeros(0), np.zeros(0))
US = 1_000_000


def tape_rows(rows):
    return pd.DataFrame(rows, columns=["slug", "us", "price", "qty"])


def ws_rows(rows):
    return pd.DataFrame(rows, columns=["slug", "us", "price", "qty", "maker_intent", "taker_intent", "taker_side"])


BOOK = {"m": (np.array([100.0, 200.0]), np.array([0.40, 0.45]), np.array([0.42, 0.47]))}


def test_equal_fills_match_once_each() -> None:
    # one taker order printed two equal fills at one time; the websocket sent only one of them
    tape = tape_rows([("m", 150 * US, 0.42, 10.0), ("m", 150 * US, 0.42, 10.0)])
    ws = ws_rows([("m", 150 * US, 0.42, 10.0, "UNDEFINED", "BUY_LONG", "BUY")])
    out, checks = label(tape, ws, BOOK, NO_GAPS)
    assert out.in_ws.tolist() == [True, False]
    assert checks["ws_matched"] == 1


def test_side_and_route_from_ws_and_from_the_book() -> None:
    tape = tape_rows([
        ("m", 150 * US, 0.42, 5.0),     # in ws, taker SELL (bought NO): ws wins over the book's "at the ask"
        ("m", 160 * US, 0.42, 7.0),     # tape only, at the ask of the message at 100 -> bought YES, inst/inst
        ("m", 250 * US, 0.45, 3.0),     # tape only, at the bid of the message at 200 -> bought NO
        ("m", 260 * US, 0.46, 2.0),     # tape only, inside the spread -> side unknown, route still inst
        ("m", 50 * US, 0.42, 1.0),      # before any book message: nothing known
        ("x", 150 * US, 0.30, 1.0),     # a market with no book: nothing known
    ])
    ws = ws_rows([("m", 150 * US, 0.42, 5.0, "BUY_SHORT", "SELL_LONG", "SELL")])
    out, checks = label(tape, ws, BOOK, NO_GAPS)
    assert out.taker.tolist() == [-1, 1, -1, 0, 0, 0]
    assert out.taker_from.tolist() == ["ws", "book", "book", "", "", ""]
    assert out.taker_route.tolist() == ["retail", "inst", "inst", "inst", "", ""]
    assert out.maker_route.tolist() == ["retail", "inst", "inst", "inst", "", ""]
    assert out.taker_intent.tolist() == ["SELL_LONG", "", "", "", "", ""]
    assert checks["agree"] == 0.0               # the book says bought YES at the ask; ws says SELL: they disagree


def test_a_recorder_gap_makes_tape_only_fills_unknown() -> None:
    G = uptime(np.array([120.0]), np.array([190.0]))     # the recorder was down from 120 to 190
    tape = tape_rows([("m", 110 * US, 0.42, 1.0), ("m", 150 * US, 0.42, 1.0), ("m", 210 * US, 0.47, 1.0)])
    out, _ = label(tape, ws_rows([]), BOOK, G)
    assert out.taker.tolist() == [1, 0, 1]
    assert out.taker_route.tolist() == ["inst", "", "inst"]


def test_a_silent_market_gets_no_route() -> None:
    # 60 recorded fills and not one from the websocket: a lost trade subscription, so the route is unknown
    tape = tape_rows([("m", (150 + i) * US, 0.42, 1.0) for i in range(60)] + [("m", 300 * US, 0.40, 1.0)])
    ws = ws_rows([])
    out, checks = label(tape, ws, BOOK, NO_GAPS)
    assert checks["silent"] == 1
    assert set(out.taker_route) == {""} and set(out.maker_route) == {""}
    assert (out.taker != 0).all()                # the side from the book is still known


def test_undefined_maker_with_retail_taker() -> None:
    tape = tape_rows([("m", 150 * US, 0.40, 4.0)])
    ws = ws_rows([("m", 150 * US, 0.40, 4.0, "UNDEFINED", "BUY_SHORT", "SELL")])
    out, _ = label(tape, ws, BOOK, NO_GAPS)
    assert (out.maker_route[0], out.taker_route[0], out.taker[0]) == ("inst", "retail", -1)


def test_an_empty_day_keeps_typed_columns() -> None:
    out, _ = label(tape_rows([]), ws_rows([]), {}, NO_GAPS)
    tbl = fills_table(out)
    assert tbl.num_rows == 0
    assert str(tbl.schema.field("slug").type) == "dictionary<values=string, indices=int32, ordered=0>"
    assert str(tbl.schema.field("taker_route").type) == "string"


def test_business_day_span() -> None:
    lo, hi = span("20261120")
    assert pd.Timestamp(lo, unit="s", tz="UTC") == pd.Timestamp("2026-11-19 22:00", tz="UTC")
    assert hi - lo == 86400
    lo, hi = span("20261101")                   # clocks went back that morning: a 25-hour business day
    assert pd.Timestamp(lo, unit="s", tz="UTC") == pd.Timestamp("2026-10-31 21:00", tz="UTC")
    assert hi - lo == 25 * 3600


TAPE_DAYS = sorted(glob.glob(data("derived", "fills", "*.parquet")))


@pytest.mark.skipif(not TAPE_DAYS or not os.path.isdir(WS_TRADES), reason="needs data/derived/fills")
def test_built_day_holds_every_ws_fill() -> None:
    path = TAPE_DAYS[-1]
    day = os.path.basename(path)[:10].replace("-", "")
    t = pd.read_parquet(path, columns=["slug", "in_ws", "taker", "taker_route", "maker_route"])
    ws = read_ws(*span(day))
    ws = ws[ws.slug.isin(set(t.slug.astype(str)))]
    assert int(t.in_ws.sum()) == len(ws)        # the join is exact: every ws fill has its tape twin
    assert 0.3 < t.in_ws.mean() < 0.95
    # The side is known wherever the websocket sent the fill or the book was being recorded (a tape-only fill
    # then has an "inst" route). The whole day's share depends on recorder uptime instead (60-91% in November).
    recorded = t.in_ws | (t.maker_route != "")
    assert (t.taker[recorded] != 0).mean() > 0.99
