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


def test_book_messages_order_repeats_levels_and_gaps(tmp_path):
    write_book(tmp_path)
    book, gaps = replay.book_messages(SLUG, START - 600, START + 600, data=str(tmp_path))
    assert [m[0] for m in book] == [START + 2, START + 5]             # sorted; the old-time repeat dropped
    assert book[0][1:] == [[490], [1234], [], []]                     # prices in 0.1c, sizes in 0.01; empty side
    assert len(book[1][1]) == replay.LEVELS and book[1][1][0] == 500  # best first, cut to LEVELS
    assert gaps and gaps[0][0] == START - 600                         # nothing recorded before the file's first arrival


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
