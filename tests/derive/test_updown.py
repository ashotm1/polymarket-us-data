"""derive.updown: the windows' rows, the index's seconds, and a day's fills, on made-up data; the built tables where
data/ holds them."""
import os

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from derive import updown as du
from derive.fees import fee_at
from derive.fills import span

SLUG = "cpc-btc-updown-5m-2026-12-24-1045z"
START = 1798109100.0


def market(**changes):
    return {"slug": SLUG, "status": "MARKET_STATUS_RESOLVED", "outcomePrices": '["1","0"]', "feeCoefficient": 0.11,
            "assetPriceTerms": {"priceToBeat": {"value": "48279.30"}, "settlementPrice": {"value": "48304.83"}}} | changes


def test_a_settled_window_is_one_row() -> None:
    r = dict(zip(du.WINDOW_COLS, du.window_row(market())))
    assert r == {"slug": SLUG, "asset": "btc", "horizon": "5m", "start": START, "end": START + 300, "target": 48279.30,
                 "final": 48304.83, "result_yes": 1.0, "status": "RESOLVED", "fee_coefficient": 0.11}


def test_an_open_window_has_no_result_and_other_markets_no_row() -> None:
    r = dict(zip(du.WINDOW_COLS, du.window_row(market(status="MARKET_STATUS_OPEN", outcomePrices='["0.41","0.59"]',
                                                      assetPriceTerms={"priceToBeat": {"value": "48279.30"}}))))
    assert np.isnan(r["result_yes"]) and np.isnan(r["final"]) and r["target"] == 48279.30
    assert du.window_row(market(slug="cpc-btc-above-day-2026-12-24-40750")) is None


def test_the_index_keeps_one_row_a_second_and_leaves_empty_seconds_out() -> None:
    def candle(t, p, n=60):
        return {"timestamp": t, "open": p, "high": p, "low": p, "close": p, "tickCount": n}
    t = du.price_table([{"series": [{"candles": [candle(11, "2.5"), candle(10, "2")]}]},
                        {"series": [{"candles": [candle(11, "2.5"), candle(12, "9", 0)]}]}, {}])
    assert t.t.tolist() == [10, 11] and t.close.tolist() == [2.0, 2.5]


def test_chunks_keep_a_market_whole() -> None:
    counts = pd.Series({"a": 3, "b": 3, "c": 5, "d": 1})
    assert du.chunks(counts, 6) == [["a", "b"], ["c", "d"]] and du.chunks(counts, 2) == [["a"], ["b"], ["c"], ["d"]]


def test_the_fee_is_charged_like_the_other_markets() -> None:
    assert fee_at("crypto", pd.Timestamp("2026-11-10", tz="UTC").timestamp()) == 0.095
    assert fee_at("crypto", START) == 0.0695


def test_a_day_of_fills_takes_its_side_from_the_websocket_the_book_or_nothing(tmp_path, monkeypatch) -> None:
    ws = tmp_path / "ws"
    monkeypatch.setattr(du, "WS", str(ws))
    monkeypatch.setattr(du, "FILLS", str(tmp_path / "fills"))
    tape = tmp_path / "tape.csv"
    rows = [(START + 1, SLUG, 0.42, 5), (START + 2, SLUG, 0.40, 7), (START + 3, "aec-atp-a-b-2026-12-24", 0.5, 9)]
    early = "cpc-btc-updown-5m-2026-12-23-2300z"                 # in the same business day, before the recording
    rows.append((1798066800.0 + 5, early, 0.6, 1))
    iso = lambda t: pd.Timestamp(t, unit="s", tz="UTC").isoformat()   # noqa: E731
    pd.DataFrame([(iso(t), s, p, q) for t, s, p, q in rows], columns=["ts", "slug", "price", "qty"]).to_csv(tape, index=False)
    us = pa.timestamp("us")
    for name in ("book", "trades"):
        os.makedirs(ws / name / "2026-12-24")
    n = 3600
    t = START - 100 + np.arange(n)
    pq.write_table(pa.table({"recv": t, "time": pa.array((t * 1e6).astype("int64")).cast(us), "slug": [SLUG] * n,
                             "state": ["OPEN"] * n, "best_bid": [0.40] * n, "best_ask": [0.42] * n}),
                   ws / "book" / "2026-12-24" / "10.parquet")
    pq.write_table(pa.table({"time": pa.array([int((START + 1) * 1e6)]).cast(us), "slug": [SLUG], "price": [0.42],
                             "qty": [5.0], "maker_intent": ["UNDEFINED"], "taker_intent": ["BUY_LONG"],
                             "taker_side": ["BUY"]}), ws / "trades" / "2026-12-24" / "10.parquet")
    r = du.build_day(("20261224", str(tape)))
    assert (r["fills"], r["markets"], r["ws_matched"], r["ws_fills"]) == (3, 2, 1, 1)
    f = pd.read_parquet(du.fills_file("20261224")).astype({"slug": str}).set_index("slug")
    assert f.loc[early, ["taker", "taker_from", "taker_route"]].tolist() == [0, "", ""]
    m = f.loc[SLUG]
    assert m.taker.tolist() == [1, -1] and m.taker_from.tolist() == ["ws", "book"]
    assert m.taker_route.tolist() == ["retail", "inst"] and m.in_ws.tolist() == [True, False]


@pytest.mark.skipif(not os.path.exists(du.WINDOWS), reason="needs data/updown/derived")
def test_the_built_windows_settle_on_their_prices() -> None:
    w = pd.read_parquet(du.WINDOWS)
    assert w.slug.is_unique and ((w.end - w.start) > 0).all()
    k = w.dropna(subset=["target", "final", "result_yes"])
    assert len(k) > 0.99 * len(w) and ((k.final >= k.target) == (k.result_yes == 1)).mean() > 0.999


BUILT = sorted(os.listdir(du.FILLS)) if os.path.isdir(du.FILLS) else []


@pytest.mark.skipif(not any(x.endswith(".parquet") for x in BUILT), reason="needs data/updown/derived/fills")
def test_a_built_day_holds_every_window_that_traded() -> None:
    name = [x for x in BUILT if x.endswith(".parquet")][-1]
    lo, hi = span(name[:10].replace("-", ""))
    t = pq.read_table(os.path.join(du.FILLS, name), columns=["slug", "t"]).to_pandas()
    assert t.t.between(lo, hi).all() and t.slug.nunique() > 400
