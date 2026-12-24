"""The charts of the up/down markets: found from their windows, read from their own folder, drawn over their window."""
import math
import os
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from charts import draw, pick, replay, sources

SLUG = "cpc-btc-updown-5m-2026-12-24-1045z"
START = 1798109100.0
DAY = "2026-12-24"


def tree(tmp_path: Path) -> Path:
    d = tmp_path / "updown" / "derived"
    for sub in ("fills", "prices/btc", f"ws/book/{DAY}", f"ws/trades/{DAY}"):
        os.makedirs(d / sub)
    pd.DataFrame({"slug": [SLUG, "cpc-btc-updown-1h-2026-12-24-1000z"], "horizon": ["5m", "1h"],
                  "start": [START, START - 2700], "target": [100.0, 90.0], "final": [101.5, 95.0],
                  "result_yes": [1.0, 1.0]}).to_parquet(d / "windows.parquet")
    pd.DataFrame({"slug": [SLUG] * 3 + ["other"], "t": START + np.array([1, 2, 3, 4]), "price": [0.5, 0.6, 0.7, 0.1],
                  "qty": [1.0, 4.0, 2.0, 1.0], "taker": [1, -1, 0, 1], "in_ws": [True, True, False, True],
                  "taker_intent": ["BUY_LONG", "", "", ""]}).to_parquet(d / "fills" / f"{DAY}.parquet")
    t = int(START) + np.arange(-120, 420)
    pd.DataFrame({"t": t, "close": 100 + np.arange(len(t)) / 100}).to_parquet(d / "prices" / "btc" / f"{DAY}.parquet")
    return d


def test_windows_are_found_by_length_day_or_slug(tmp_path: Path) -> None:
    tree(tmp_path)
    data = str(tmp_path)
    assert [m.slug for m in pick.windows("5m", DAY, data=data)] == [SLUG] and pick.windows("5m", "2026-12-23", data=data) == []
    m = pick.windows(slug=SLUG, data=data)[0]
    assert (m.yes_name, m.no_name, m.start, m.closed, m.target, m.window) == ("Up", "Down", START, START + 300, 100.0, True)
    assert draw.result_text(m) == "Up won: from $100.00 to $101.50"
    later = pick.windows(slug="cpc-btc-updown-5m-2026-12-24-2300z", data=data)[0]       # not settled: no prices yet
    assert math.isnan(later.target) and draw.result_text(later) == "not settled"
    assert pick.windows(slug="aec-atp-a-b", data=data) == []


def test_a_window_without_a_book_shows_the_tape_and_the_index(tmp_path: Path) -> None:
    tree(tmp_path)
    data = str(tmp_path)
    m = pick.windows(slug=SLUG, data=data)[0]
    with pytest.raises(LookupError):
        sources.ws(m, data=data)
    book, trades = sources.tape(m, data)
    index = sources.index(m, data)
    assert index is not None and trades.known is not None
    assert len(index.time) == 421 and trades.known.tolist() == [True, True, False]
    fig = draw.figure(m, book, trades, span=draw.view(m), index=index)
    names = [t.name for t in fig.data]
    assert {"bought Up", "bought Down", "taker unknown", "index less the target"} <= set(names)
    dots = {t.name: list(t.y) for t in fig.data if getattr(t, "mode", "") == "markers"}
    assert np.allclose(dots["bought Down"], [0.4]) and np.allclose(dots["taker unknown"], [0.7])
    assert fig.layout.xaxis.range[0] == draw.utc(START - 60) and "BTC Up or Down 5m" in fig.layout.title.text


def test_a_recorded_window_is_read_from_its_own_folder(tmp_path: Path) -> None:
    d = tree(tmp_path)
    data = str(tmp_path)
    t = START + np.arange(0, 100.0)
    us = pa.array((t * 1e6).astype("int64")).cast(pa.timestamp("us"))
    n = len(t)
    pq.write_table(pa.table({
        "time": us, "recv": t + 0.1, "slug": [SLUG] * n, "best_bid": [0.4] * n, "best_ask": [0.42] * n,
        "bid_qty": [5.0] * n, "ask_qty": [6.0] * n, "bid_px": [[0.4]] * n, "bid_sz": [[5.0]] * n, "ask_px": [[0.42]] * n,
        "ask_sz": [[6.0]] * n}), d / "ws" / "book" / DAY / "10.parquet")
    book, _ = sources.ws(pick.windows(slug=SLUG, data=data)[0], data=data)
    assert len(book.bid) == n and book.bid[0] == 0.4
    msgs = replay.book_messages(SLUG, START, START + 300, data)
    assert len(msgs) == n and msgs[0][1:] == [[400], [500], [420], [600]]
    assert len(replay.fills(SLUG, START, START + 300, data)) == 3
    gaps = replay.recorder_gaps(START - 60.5, START + 300, SLUG, data)
    assert [[round(a - START, 1), round(b - START, 1)] for a, b in gaps] == [[-60.5, 0.1], [99.1, 300.0]]


def test_a_case_carries_the_index(tmp_path: Path) -> None:
    case = {"id": "x", "t0": START, "moment": START + 5, "book": [], "fills": [], "marks": [], "gaps": [], "score": [],
            "index": [[START, 100.0], [START + 1, 100.25]], "target": 100.0}
    p = replay.pack(case)
    assert p["index"] == [[0, 10000], [1000, 10025]] and p["target"] == 100.0 and "index" not in replay.pack(
        {k: v for k, v in case.items() if k != "index"})
