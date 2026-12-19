#!/usr/bin/env python3
"""Live state of one or more markets, right now.

    python -m polymarket.snapshot SLUG [SLUG ...]
    python -m polymarket.snapshot SLUG --depth 10      more order book levels

Everything here comes from the public gateway, so no API key is needed and the
SDK is not imported: two plain GETs per market, one for the market's metadata
and one for its order book, which also carries the price and volume stats.

This is a point-in-time view. Price history is a separate public endpoint,
/v1/price-history (see docs.polymarket.us), which the SDK does not wrap.
Prices are for the YES side; the NO side mirrors it, so buying NO costs
1 - best bid and selling NO gets 1 - best ask.

Taker fee is the exchange's published formula, per share:

    fee = feeCoefficient * p * (1 - p)

using the market's own coefficient rather than an assumed one.
"""
import argparse
import json
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone
from typing import Any

from . import GATEWAY
from .isotime import iso_datetime

# Public endpoints allow 20 req/sec per IP. Two calls per market at this pace
# stays far under it even for a long list of slugs.
REQUEST_INTERVAL = 0.1
MAX_RETRIES = 5


def get(path: str) -> Any:
    """GET a gateway path as JSON. None on 404, backoff on 429."""
    req = urllib.request.Request(GATEWAY + path, headers={"User-Agent": "polymarket-us-data"})
    for attempt in range(MAX_RETRIES):
        try:
            with urllib.request.urlopen(req, timeout=20) as r:
                return json.load(r)
        except urllib.error.HTTPError as e:
            if e.code == 404:
                return None
            if e.code != 429:
                raise
            wait = 2**attempt
            print(f"  rate limited, backing off {wait}s")
            time.sleep(wait)
    raise SystemExit("Still rate limited after retries. Wait a while before rerunning.")


def px(d: Any) -> float | None:
    """Pull a price out of an {value, currency} object."""
    v = (d or {}).get("value")
    return float(v) if v is not None else None


def num(s: Any) -> float | None:
    return float(s) if s not in (None, "") else None


def ago(ts: str | None, now: datetime) -> str:
    t = iso_datetime(ts)
    if t is None:
        return "?"
    s = int((now - t).total_seconds())
    if s < 60:
        return f"{s}s ago"
    if s < 3600:
        return f"{s // 60}m ago"
    if s < 86400:
        return f"{s // 3600}h{s % 3600 // 60:02d}m ago"
    return f"{s // 86400}d ago"


def f4(v: float | None) -> str:
    return f"{v:.4f}" if v is not None else "-"


def show(slug: str, depth: int, now: datetime) -> None:
    meta = get(f"/v1/market/slug/{slug}")
    time.sleep(REQUEST_INTERVAL)
    book = get(f"/v1/markets/{slug}/book")
    if meta is None or book is None:
        print(f"\n{slug}\n  not found")
        return
    m, b = meta["market"], book["marketData"]
    st = b.get("stats") or {}
    bids, offers = b.get("bids") or [], b.get("offers") or []

    bid = px(bids[0]["px"]) if bids else None
    ask = px(offers[0]["px"]) if offers else None
    state = (b.get("state") or "").replace("MARKET_STATE_", "")
    kind = "/".join(x for x in (m.get("category"), m.get("sportsMarketType")) if x)
    stamp = iso_datetime(b.get("transactTime"))

    print()
    print(f"{m.get('question') or slug}  -  {m.get('title') or ''}")
    print(f"{slug}   {state}   {kind}   "
          f"as of {stamp:%Y-%m-%d %H:%M:%S} UTC" if stamp else f"{slug}   {state}   {kind}")
    print()

    last_qty = num(st.get("lastTradeQty"))
    print(f"  price     current {f4(px(st.get('currentPx')))}   "
          f"last {f4(px(st.get('lastTradePx')))}"
          + (f" ({last_qty:,.0f} sh, {ago(st.get('lastTradeSetTime'), now)})" if last_qty else ""))
    if bid is not None and ask is not None:
        print(f"  quote     bid {bid:.4f} / ask {ask:.4f}   spread {(ask - bid) * 100:.2f}c   "
              f"mid {(bid + ask) / 2:.4f}")
        print(f"  NO side   buy at {1 - bid:.4f}   sell at {1 - ask:.4f}")
    else:
        print(f"  quote     bid {f4(bid)} / ask {f4(ask)}   (one side of the book is empty)")

    opened = iso_datetime(st.get("openSetTime"))
    since = f"since {opened:%Y-%m-%d}" if opened else ""
    print(f"  range     open {f4(px(st.get('openPx')))}   high {f4(px(st.get('highPx')))}   "
          f"low {f4(px(st.get('lowPx')))}   {since}")
    shares, notional = num(st.get("sharesTraded")), px(st.get("notionalTraded"))
    if shares is not None:
        print(f"  volume    {shares:,.0f} shares"
              + (f"   ${notional:,.0f} traded" if notional is not None else ""))
    oi = num(st.get("openInterest"))
    if oi is not None:
        print(f"  open int  {oi:,.0f} shares")

    theta = m.get("feeCoefficient")
    if theta is not None and ask is not None:
        fee = theta * ask * (1 - ask)
        print(f"  fee       coefficient {theta}  ->  taker {fee * 100:.2f}c/share at the ask "
              f"({fee / ask:.2%} of price)")

    print()
    print(f"  book, top {depth}      {'bids':>18}   {'offers':>18}")
    for i in range(min(depth, max(len(bids), len(offers)))):
        lb = (f"{px(bids[i]['px']):.4f} {num(bids[i]['qty']):>11,.0f}" if i < len(bids) else "")
        lo = (f"{px(offers[i]['px']):.4f} {num(offers[i]['qty']):>11,.0f}" if i < len(offers) else "")
        print(f"  {'':<17} {lb:>18}   {lo:>18}")
    tb = sum(num(x["qty"]) or 0.0 for x in bids[:depth])
    to = sum(num(x["qty"]) or 0.0 for x in offers[:depth])
    print(f"  {'shares shown':<17} {tb:>18,.0f}   {to:>18,.0f}")
    print(f"  {'levels in book':<17} {len(bids):>18}   {len(offers):>18}")


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("slugs", nargs="+", help="market slug(s), e.g. from trades.csv")
    ap.add_argument("--depth", type=int, default=5, help="order book levels to show")
    args = ap.parse_args()

    now = datetime.now(timezone.utc)
    for i, slug in enumerate(args.slugs):
        if i:
            time.sleep(REQUEST_INTERVAL)
        show(slug, args.depth, now)


if __name__ == "__main__":
    main()
