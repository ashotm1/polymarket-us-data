"""polymarket.index_price: the query, the answer's seconds, and the target read off them."""
from polymarket import index_price
from polymarket.updown import at


def test_the_seconds_come_sorted_and_without_empty_ones() -> None:
    def candle(t: int, p: str, n: int = 60) -> dict[str, object]:
        return {"timestamp": t, "open": p, "high": p, "low": p, "close": p, "tickCount": n}
    answer = {"series": [{"candles": [candle(12, "2.5"), candle(11, "2"), candle(13, "9", 0)]}]}
    assert index_price.seconds(answer) == [(11, 2.0), (12, 2.5)] and index_price.seconds({}) == []
    assert ("assets", "crypto:btc") in index_price.params("btc", 1.5, 2) and ("from", "1") in index_price.params("btc", 1.5, 2)


def test_the_target_is_the_price_of_the_second_before_the_start() -> None:
    w = at("btc", "5m", 1798109100.0)
    assert index_price.at_start(w, [(1798109098, 1.0), (1798109099, 2.0), (1798109100, 3.0)]) == 2.0
    assert index_price.at_start(w, [(1798109100, 3.0)]) is None
