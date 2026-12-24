"""The index the up/down markets settle on (BRTI for Bitcoin), second by second, from the exchange's public API.

GET /v1/asset-prices/history gives one candle a second; within a second the price does not move, so its four prices are
one number. The newest second is there within a second of its end. An answer holds at most MOST candles and is cut there
without a word, so a longer span takes several requests. The history starts on 2026-09-01.

An up/down window's target is the price of the second before its start, and its final price that of the second before its
end (derive/updown.py): `at_start` reads the target off the index, for a window whose market does not show it yet.
"""
from typing import Any

import httpx

from . import GATEWAY
from .updown import CATEGORY, Window

PATH = "/v1/asset-prices/history"
MOST = 3600                                   # candles in one answer
HEADERS = {"User-Agent": "polymarket-us-data"}
TIMEOUT = 5.0


def params(asset: str, t0: float, t1: float) -> list[tuple[str, str | int | float | bool | None]]:
    """The query for the seconds from t0 to t1, both included."""
    return [("assets", f"{CATEGORY}:{asset}"), ("from", str(int(t0))), ("to", str(int(t1))),
            ("bucket", "ASSET_PRICE_BUCKET_1S")]


def seconds(answer: dict[str, Any]) -> list[tuple[int, float]]:
    """(the second's start, its price) in time order; a second without a price is left out."""
    return sorted((int(c["timestamp"]), float(c["close"])) for s in answer.get("series") or []
                  for c in s.get("candles") or [] if int(c.get("tickCount") or 0) > 0)


def read(asset: str, t0: float, t1: float) -> list[tuple[int, float]]:
    """The seconds from t0 to t1, in as many requests as that takes."""
    out: list[tuple[int, float]] = []
    with httpx.Client(base_url=GATEWAY, timeout=TIMEOUT, headers=HEADERS) as http:
        a = int(t0)
        while a <= t1:
            b = min(a + MOST - 1, int(t1))
            r = http.get(PATH, params=params(asset, a, b))
            r.raise_for_status()
            out += seconds(r.json())
            a = b + 1
    return out


def at_start(w: Window, prices: list[tuple[int, float]]) -> float | None:
    """The window's target, from these seconds; None when they do not hold it."""
    return dict(prices).get(int(w.start) - 1)
