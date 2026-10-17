#!/usr/bin/env python3
"""Fetch full Polymarket US activity history for the account owning the API key
in POLYMARKET_KEY_ID / POLYMARKET_SECRET_KEY (env or local .env).

Paces requests well under the documented 20 req/sec limit and backs off on 429.
Partial results are saved after every page, so an interruption never loses work.

Usage:
    python fetch_trades.py --out polymarket_activities.json
"""
import argparse
import json
import os
import time

from polymarket_us import PolymarketUS, RateLimitError

import paths

# Documented ceiling is 20 req/sec per API key. Pagination is sequential, so
# request latency dominates anyway; this just removes self-imposed slack.
REQUEST_INTERVAL = 0.05
MAX_RETRIES = 5


def load_dotenv(path=paths.ENV):
    if not os.path.exists(path):
        return
    with open(path) as f:
        for line in f:
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, _, value = line.partition("=")
            key, value = key.strip(), value.strip()
            if value and key not in os.environ:
                os.environ[key] = value


def activity_key(a):
    """Stable identity for an activity, so refetches can skip known records."""
    body = a.get("trade") or a.get("positionResolution") or {}
    if body.get("id"):
        return f"t:{body['id']}"
    if body.get("tradeId"):
        return f"r:{body['tradeId']}:{body.get('marketSlug','')}"
    for tx in (a.get("accountBalanceChange") or {}).get("transactions", []):
        if tx.get("transactionId"):
            return f"b:{tx['transactionId']}"
    return f"j:{json.dumps(a, sort_keys=True)[:200]}"


def activity_date(batch):
    """Oldest date in a page, so progress is visible while paging back."""
    stamps = []
    for a in batch:
        body = a.get("trade") or a.get("positionResolution") or {}
        stamps.append(body.get("createTime") or body.get("updateTime") or "")
        for tx in (a.get("accountBalanceChange") or {}).get("transactions", []):
            stamps.append(tx.get("createTime") or "")
    stamps = [s[:10] for s in stamps if s]
    return min(stamps) if stamps else "?"


def get_page(client, params):
    for attempt in range(MAX_RETRIES):
        try:
            return client.portfolio.activities(params)
        except RateLimitError:
            wait = 2**attempt
            print(f"Rate limited, backing off {wait}s")
            time.sleep(wait)
    raise SystemExit("Still rate limited after retries. Wait a while before rerunning.")


def fetch_all(client, out_path, limit=100, sort_order="SORT_ORDER_DESCENDING", full=False):
    """Page newest-first, stopping once a page contains only records already
    saved. Pass full=True to ignore the existing file and refetch everything."""
    known = []
    if not full and os.path.exists(out_path):
        known = json.load(open(out_path))
    known_keys = {activity_key(a) for a in known}
    if known_keys:
        print(f"  {len(known_keys)} activities already saved, fetching only newer")

    fresh = []
    cursor = None
    while True:
        params = {"limit": limit, "sortOrder": sort_order}
        if cursor:
            params["cursor"] = cursor

        page = get_page(client, params)
        batch = page.get("activities", [])
        new = [a for a in batch if activity_key(a) not in known_keys]
        fresh.extend(new)
        print(f"  +{len(new):>3} new ({len(fresh)} total)   reached {activity_date(batch)}")

        # Newest-first, so a page with nothing new means we've caught up.
        if batch and not new:
            break

        cursor = page.get("nextCursor")
        if page.get("eof") or not cursor:
            break
        time.sleep(REQUEST_INTERVAL)

    merged = fresh + known
    with open(out_path, "w") as f:
        json.dump(merged, f, separators=(",", ":"))
    return merged


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", default=paths.data("polymarket_activities.json"))
    parser.add_argument(
        "--sort-order",
        default="SORT_ORDER_DESCENDING",
        choices=["SORT_ORDER_DESCENDING", "SORT_ORDER_ASCENDING"],
    )
    parser.add_argument(
        "--full", action="store_true", help="refetch everything, ignoring saved data"
    )
    args = parser.parse_args()

    load_dotenv()
    key_id = os.environ.get("POLYMARKET_KEY_ID")
    secret_key = os.environ.get("POLYMARKET_SECRET_KEY")
    if not key_id or not secret_key:
        raise SystemExit(
            "Set POLYMARKET_KEY_ID and POLYMARKET_SECRET_KEY (env or .env) first."
        )

    client = PolymarketUS(key_id=key_id, secret_key=secret_key)
    try:
        activities = fetch_all(
            client, args.out, sort_order=args.sort_order, full=args.full
        )
    finally:
        client.close()

    print(f"Wrote {len(activities)} activities to {args.out}")


if __name__ == "__main__":
    main()
