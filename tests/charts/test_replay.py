"""charts.replay: book messages, fills and packing, on small made-up data."""
import os
from datetime import datetime, timezone

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

from charts import replay

START = datetime(2026, 10, 21, 12, tzinfo=timezone.utc).timestamp()
SLUG = "aec-wta-aaa-bbb-2026-10-21"


def us(s):
    return np.datetime64(int((START + s) * 1e6), "us")


def write_book(tmp_path):
    hour = datetime.fromtimestamp(START, timezone.utc)
    d = os.path.join(tmp_path, "derived", "ws", "book", hour.strftime("%Y-%m-%d"))
    os.makedirs(d, exist_ok=True)
    levels = [round(0.50 - i / 100, 2) for i in range(12)]
    pq.write_table(pa.table({
        # out of time order, a repeat of an unchanged book (old time), another market
        "time": pa.array([us(5), us(2), us(-3600), us(3)], pa.timestamp("us")),
        "recv": [START + 5.3, START + 2.3, START + 7.0, START + 3.3],
        "slug": [SLUG, SLUG, SLUG, "other"],
        "bid_px": [levels, [0.49], [0.40], [0.10]], "bid_sz": [[1.0] * 12, [12.345], [1.0], [1.0]],
        "ask_px": [[0.52], [], [0.60], [0.20]], "ask_sz": [[3.0], [], [1.0], [1.0]],
    }), os.path.join(d, hour.strftime("%H") + ".parquet"))


def test_book_messages_order_repeats_levels(tmp_path):
    write_book(tmp_path)
    book = replay.book_messages(SLUG, START - 600, START + 600, data=str(tmp_path))
    assert [m[0] for m in book] == [START + 2, START + 5]             # sorted; the old-time repeat dropped
    assert book[0][1:] == [[490], [1234], [], []]                     # prices in 0.1c, sizes in 0.01; empty side
    assert len(book[1][1]) == replay.LEVELS and book[1][1][0] == 500  # best first, cut to LEVELS


def test_cut_gaps():
    gaps = [(50.0, 120.0), (10.0, 20.0), (300.0, 400.0), (130.0, 140.0)]
    assert replay.cut_gaps(gaps, 100.0, 350.0) == [[100.0, 120.0], [130.0, 140.0], [300.0, 350.0]]


def test_fills_from_business_days(tmp_path):
    d = os.path.join(tmp_path, "derived", "fills")
    os.makedirs(d)
    day = datetime.fromtimestamp(START, timezone.utc).strftime("%Y-%m-%d")
    pq.write_table(pa.table({"slug": [SLUG, SLUG, SLUG, SLUG, "other"],
                             "t": [START + 10, START + 9000, START + 5, START + 5, START + 11],
                             "price": [0.52, 0.55, 0.60, 0.59, 0.3], "qty": [5.0, 1.0, 3.0, 2.0, 2.0],
                             "taker": pa.array([1, -1, 1, 0, 0], pa.int8()),
                             "in_ws": [True, True, True, False, False],
                             "taker_intent": ["BUY_LONG", "BUY_SHORT", "SELL_SHORT", "", ""]}),
                   os.path.join(d, day + ".parquet"))
    # in time order, the tape's order kept within one time (0.60 before 0.59), out-of-span and other markets left out
    assert replay.fills(SLUG, START, START + 3600, data=str(tmp_path)) == [
        [START + 5, 0.60, 3.0, 1, True, "SELL_SHORT"], [START + 5, 0.59, 2.0, 0, False, ""],
        [START + 10, 0.52, 5.0, 1, True, "BUY_LONG"]]


def test_websocket_trades_after_the_fills_table(tmp_path):
    # the fills table's newest business day is the day before START's: it ends at 17:00 New York that day, so
    # the websocket's trades stand in after it (taker BUY = bought YES), and the table's rows before it are kept
    write_book(tmp_path)
    prev = datetime.fromtimestamp(START - 86400, timezone.utc).strftime("%Y-%m-%d")
    end = replay.fills_end([prev + ".parquet"])
    assert datetime.fromtimestamp(end, replay.NEW_YORK).strftime("%Y-%m-%d %H:%M") == prev + " 17:00"
    d = os.path.join(tmp_path, "derived", "fills")
    os.makedirs(d)
    pq.write_table(pa.table({"slug": [SLUG], "t": [end - 10.0], "price": [0.5], "qty": [1.0],
                             "taker": pa.array([0], pa.int8()), "in_ws": [False], "taker_intent": [""]}),
                   os.path.join(d, prev + ".parquet"))
    hour = datetime.fromtimestamp(START, timezone.utc)
    t = os.path.join(tmp_path, "derived", "ws", "trades", hour.strftime("%Y-%m-%d"))
    os.makedirs(t)
    pq.write_table(pa.table({"time": pa.array([us(4), us(1), us(3)], pa.timestamp("us")), "slug": [SLUG, SLUG, "other"],
                             "price": [0.51, 0.49, 0.2], "qty": [2.0, 1.0, 1.0], "taker_side": ["SELL", "BUY", "BUY"],
                             "taker_intent": ["UNDEFINED", "BUY_LONG", "BUY_LONG"]}),
                   os.path.join(t, hour.strftime("%H") + ".parquet"))
    assert replay.fills(SLUG, end - 60, START + 600, data=str(tmp_path)) == [
        [end - 10.0, 0.5, 1.0, 0, False, ""],
        [START + 1, 0.49, 1.0, 1, True, "BUY_LONG"], [START + 4, 0.51, 2.0, -1, True, "UNDEFINED"]]


def test_orders_open_and_page_options(tmp_path):
    case = {"id": "m1", "t0": START, "moment": START + 60, "open": START - 30, "yes_name": "A", "no_name": "B",
            "focus_yes": True, "book": [[START + 1, [490], [100], [520], [300]]], "fills": [], "score": [],
            "marks": [], "gaps": [],
            "orders": [[START + 60, "o1", "BUY_SHORT", 0.48, 10.0, "maker", 2, "Bought B at 48c x 10 (maker)"]]}
    p = replay.pack(case)
    assert p["open_ms"] == -30000 and p["start_ms"] == -30000           # the open time widens the case's span
    assert p["orders"] == [[60000, "o1", "BUY_SHORT", 480, 1000, "maker", 2, "Bought B at 48c x 10 (maker)"]]
    form = [{"key": "market", "label": "The market", "kind": "text"}]
    html = open(replay.write(str(tmp_path), "b2", [case], form=form, lock=False, store="shared"), encoding="utf-8").read()
    assert "/*FORM*/" not in html and "/*LOCK*/" not in html and "/*STORE*/" not in html
    assert '"key": "market"' in html and "const LOCK = false;" in html and 'const STORE = "shared";' in html
    assert '"orders": [["o1", ' in html                                  # the listing carries the orders for the CSV


def test_pack_and_write(tmp_path):
    case = {"id": "e1", "label": "1. A vs B", "t0": START, "moment": START + 60, "yes_name": "A", "no_name": "B",
            "focus_yes": False, "book": [[START + 1, [490], [100], [520], [300]]],
            "fills": [[START + 2, 0.515, 2.5, -1, True, "BUY_SHORT"]], "score": [[START + 3, "0-0:15-0", "point", 1]],
            "marks": [[START + 60, 0.52, 10.0, "BUY_SHORT", "taker", True]], "gaps": [[START + 70, START + 200]]}
    p = replay.pack(case)
    assert p["moment_ms"] == 60000 and p["book"][0][0] == 1000 and p["fills"][0] == [2000, 515, 250, -1, 1, "BUY_SHORT"]
    assert p["marks"][0][:3] == [60000, 520, 1000] and p["gaps"] == [[70000, 200000]]
    assert p["start_ms"] == 1000 and p["end_ms"] == 60000
    page = replay.write(str(tmp_path), "b1", [case])
    html = open(page, encoding="utf-8").read()
    assert '"id": "e1"' in html and "/*CASES*/" not in html and '"b1"' in html
    assert os.path.exists(os.path.join(tmp_path, "cases", "e1.js"))


def test_spans_are_packed_and_listed(tmp_path):
    case = {"id": "a", "t0": START, "moment": START + 1, "book": [], "fills": [], "score": [], "marks": [], "gaps": [],
            "spans": [[START, START + 2.5, 0, "calm"], [START + 1, START + 9, 1, ""]]}
    assert replay.pack(case)["spans"] == [[0, 2500, 0, "calm"], [1000, 9000, 1, ""]]
    page = open(replay.write(str(tmp_path), "b", [case, {**case, "id": "c", "spans": []}]), encoding="utf-8").read()
    assert '{"id": "a", "label": "a", "spans": true}' in page and '{"id": "c", "label": "c"}' in page


def test_a_story_is_packed_in_ms_and_listed(tmp_path):
    case = {"id": "a", "t0": START, "moment": START + 1, "book": [], "fills": [], "score": [], "marks": [], "gaps": [],
            "spans": [[START, START + 2.5, 0, "calm"]], "story": [[START, START + 2.5, "A 50 to 52c", "A won a point."]], "story_title": "The story"}
    packed = replay.pack(case)
    assert packed["story"] == [[0, 2500, "A 50 to 52c", "A won a point."]] and packed["story_title"] == "The story"
    assert "story" not in replay.pack({**case, "story": []})
    page = open(replay.write(str(tmp_path), "b", [case]), encoding="utf-8").read()
    assert '{"id": "a", "label": "a", "spans": true, "story": true}' in page
