"""charts: picking, both sources and the figure, on small made-up data."""
import gzip
import json
import os
import random
from datetime import datetime, timezone

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

from charts import draw, pick, sources

START = datetime(2026, 10, 21, 12, tzinfo=timezone.utc).timestamp()


def market(slug="aec-wta-aaa-bbb-2026-10-21", sport="tennis", closed=START + 7200, result="1"):
    return pick.Market(slug, sport, "wta", START, closed, "Anna", "Bea", result)


def test_candidates_filter_and_slug():
    t = pa.table({"slug": ["aec-wta-x", "aec-atp-y", "aec-setkameua-z", "aec-wta-old"],
                  "sport": ["tennis", "tennis", "table tennis", "tennis"],
                  "league": ["wta", "atp", "setkameua", "wta"],
                  "game_start": ["2026-10-21T12:00:00Z", "2026-10-21T13:00:00Z", "2026-10-20T09:00:00Z",
                                 "2026-09-01T10:00:00Z"],
                  "closed_at": [""] * 4, "yes_team": ["A"] * 4, "no_team": ["B"] * 4, "result_yes": ["1"] * 4})
    have = {"aec-wta-x", "aec-atp-y", "aec-setkameua-z", "aec-wta-old"}
    rng = random.Random(1)
    assert {m.slug for m in pick.candidates(t, have, league="WTA", rng=rng)} == {"aec-wta-x", "aec-wta-old"}
    assert [m.slug for m in pick.candidates(t, have, sport="table-tennis", rng=rng)] == ["aec-setkameua-z"]
    assert {m.slug for m in pick.candidates(t, have, date="2026-10-21", rng=rng)} == {"aec-wta-x", "aec-atp-y"}
    assert {m.slug for m in pick.candidates(t, have, source="ws", rng=rng)} == {"aec-wta-x", "aec-atp-y",
                                                                               "aec-setkameua-z"}
    assert [m.slug for m in pick.candidates(t, {"aec-atp-y"}, rng=rng)] == ["aec-atp-y"]
    assert [m.slug for m in pick.candidates(t, set(), slug="aec-wta-old")] == ["aec-wta-old"]


def write_minute(tmp_path, m, points):
    path = sources.minute_path(m, str(tmp_path))
    os.makedirs(os.path.dirname(path))
    with gzip.open(path, "wt") as f:
        json.dump({"history": points}, f)


def test_minute_prices_and_gaps(tmp_path):
    m = market()
    t = int(START)
    write_minute(tmp_path, m, [
        {"timestamp": t, "longPrice": 0.60, "shortPrice": 0.42},          # bid 0.58, ask 0.60
        {"timestamp": t + 60, "longPrice": 0.55, "shortPrice": 0.40},     # crossed: no price
        {"timestamp": t + 120, "longPrice": 1, "shortPrice": 0},          # a pause...
        {"timestamp": t + 180, "longPrice": 0.70, "shortPrice": 0.32},    # ...since prices come back
        {"timestamp": t + 240, "longPrice": 1, "shortPrice": 0},          # settled
    ])
    b = sources.minute(m, str(tmp_path))
    assert b.time[0] == np.datetime64(int((START + 60) * 1000), "ms")    # drawn at the end of its minute
    assert np.allclose(b.bid[[0, 3]], [0.58, 0.68]) and np.allclose(b.ask[[0, 3]], [0.60, 0.70])
    assert np.isnan(b.ask[[1, 2, 4]]).all()
    assert [g[2] for g in b.gaps] == ["crossed", "paused (1/0)", "settled (1/0)"]


def write_hour(tmp_path, kind, stamp, table):
    d = os.path.join(tmp_path, "derived", "ws", kind, stamp.strftime("%Y-%m-%d"))
    os.makedirs(d, exist_ok=True)
    pq.write_table(table, os.path.join(d, stamp.strftime("%H") + ".parquet"))


def test_ws_last_per_second_trades_and_missing_hours(tmp_path):
    m = market()
    hour = datetime.fromtimestamp(START, timezone.utc).replace(tzinfo=None)
    us = lambda s: np.datetime64(int((START + s) * 1e6), "us")
    write_hour(tmp_path, "book", hour, pa.table({
        "time": pa.array([us(1.1), us(1.9), us(5), us(6)], pa.timestamp("us")),
        "recv": [START + 1.2, START + 2.0, START + 5.1, START + 6.1],
        "slug": [m.slug, m.slug, m.slug, "other"],
        "best_bid": [0.50, 0.51, 0.52, 0.9], "best_ask": [0.53, 0.54, 0.55, 0.95],
        "bid_qty": [1.0, 2.0, 3.0, 4.0], "ask_qty": [1.0, 1.0, 1.0, 1.0]}))
    write_hour(tmp_path, "trades", hour, pa.table({
        "time": pa.array([us(2), us(3)], pa.timestamp("us")), "slug": [m.slug, m.slug],
        "price": [0.54, 0.52], "qty": [5.0, 1.0], "taker_side": ["BUY", "SELL"]}))
    b, tr = sources.ws(m, hours=2, data=str(tmp_path))
    assert np.allclose(b.bid, [0.51, 0.52])                     # last message of second 1, then second 5
    assert list(tr.taker_yes) == [True, False] and np.allclose(tr.qty, [5, 1])
    assert any(g[2] == "no recording" for g in b.gaps)          # the hour before the start has no file
    fig = draw.figure(m, b, tr, [draw.Mark(START + 3, 0.52, "here")], source="websocket")
    names = [t.name for t in fig.data]
    assert "bought Anna" in names and "bought Bea" in names and "marks" in names
    dots = {t.name: list(t.y) for t in fig.data if t.name and t.name.startswith("bought")}
    assert np.allclose(dots["bought Bea"], [0.48])              # a YES sell is bought NO at 1 - price


def test_figure_minute_only_has_no_volume_panel(tmp_path):
    m = market(result="0")
    write_minute(tmp_path, m, [{"timestamp": int(START), "longPrice": 0.6, "shortPrice": 0.42}])
    fig = draw.figure(m, sources.minute(m, str(tmp_path)), span=draw.view(m, pre=2))
    assert not any(t.type == "bar" for t in fig.data)
    assert "Bea won" in fig.layout.title.text
    assert fig.layout.xaxis.range[0] == draw.utc(START - 7200)            # opens 2 h before the start


def test_view_ends_at_settlement_or_hours():
    assert draw.view(market(closed=START + 3600), pre=1) == (START - 3600, START + 3900)
    assert draw.view(market(closed=START + 30 * 86400), pre=1, hours=6) == (START - 3600, START + 6 * 3600)
    assert draw.view(market(), pre=None) is None
