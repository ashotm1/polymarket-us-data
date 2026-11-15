#!/usr/bin/env python3
"""Flatten the raw Polymarket activity dump into slim per-trade records.

The raw dump repeats full market metadata and both counterparties' order
details on every trade, which makes it ~17KB per row. This keeps only the
fields needed for analysis and writes a compact CSV plus a market lookup.
"""
import argparse
import csv
import json

from derive import data


def amount(d):
    """Pull a decimal out of an {value, currency} object."""
    if not d:
        return None
    v = d.get("value")
    return float(v) if v is not None else None


def my_order(trade):
    """The side of the trade belonging to this account."""
    return trade["aggressor"] if trade.get("isAggressor") else trade["passive"]


def normalize_trades(activities):
    rows = []
    for a in activities:
        if a.get("type") != "ACTIVITY_TYPE_TRADE":
            continue
        t = a["trade"]
        mine = my_order(t)
        market = t.get("market") or {}

        outcome = mine.get("outcomeSide")
        price = amount(t.get("price"))
        # trade.price is always YES-denominated; a NO share actually costs
        # 1 - price. Verified against cost/qty on every NO trade.
        eff_price = price if outcome == "OUTCOME_SIDE_YES" else 1.0 - price

        rows.append(
            {
                "trade_id": t.get("id"),
                "order_id": mine.get("id"),
                "time": t.get("createTime"),
                "market_slug": t.get("marketSlug"),
                "question": market.get("question"),
                "category": market.get("category"),
                "market_type": market.get("sportsMarketType") or market.get("marketType"),
                "end_date": market.get("endDate"),
                "outcome_side": outcome,
                "side": mine.get("side"),
                "intent": mine.get("intent"),
                "price_yes": price,
                "price": eff_price,
                "qty": float(t.get("qtyDecimal") or t.get("qty") or 0),
                "cost": amount(t.get("cost")),
                "fee_order_cumulative": amount(mine.get("commissionNotionalTotalCollected")),
                "limit_price": amount(mine.get("price")),
                "is_aggressor": t.get("isAggressor"),
            }
        )
    rows.sort(key=lambda r: r["time"] or "")
    return rows


def collect_markets(activities):
    """One record per market, including how it resolved when known."""
    markets: dict[str, dict] = {}
    for a in activities:
        t = a.get("trade") or a.get("positionResolution") or {}
        market = t.get("market")
        if not market:
            continue
        slug = market.get("slug") or t.get("marketSlug")
        if not slug:
            continue
        prev = markets.get(slug)
        # Prefer the most recently updated copy, it has final resolution state.
        if prev and (prev.get("updatedAt") or "") >= (market.get("updatedAt") or ""):
            continue
        markets[slug] = market
    return markets


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--src", default=data("polymarket_activities.json"))
    parser.add_argument("--trades-out", default=data("trades.csv"))
    parser.add_argument("--markets-out", default=data("markets.json"))
    args = parser.parse_args()

    with open(args.src) as f:
        activities = json.load(f)

    rows = normalize_trades(activities)
    with open(args.trades_out, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)

    markets = collect_markets(activities)
    slim = {
        slug: {
            "question": m.get("question"),
            "category": m.get("category"),
            "outcomes": m.get("outcomes"),
            "outcomePrices": m.get("outcomePrices"),
            "status": m.get("status"),
            "closed": m.get("closed"),
            "endDate": m.get("endDate"),
            "sportsMarketType": m.get("sportsMarketType"),
        }
        for slug, m in markets.items()
    }
    with open(args.markets_out, "w") as f:
        json.dump(slim, f, indent=2)

    print(f"Wrote {len(rows)} trades to {args.trades_out}")
    print(f"Wrote {len(slim)} markets to {args.markets_out}")


if __name__ == "__main__":
    main()
