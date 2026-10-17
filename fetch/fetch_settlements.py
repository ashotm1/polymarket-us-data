#!/usr/bin/env python3
"""Fetch authoritative settlement prices for every market traded.

The settlement endpoint is public (no auth) and returns the final YES price,
so a YES share pays `settlement` and a NO share pays `1 - settlement`.

Results are cached, so rerunning only fetches markets not already known.
"""
import argparse
import json
import os
import time

from polymarket_us import PolymarketUS, NotFoundError, RateLimitError

import paths

# Public endpoint, 20 req/sec per IP. Latency dominates; this keeps a margin.
REQUEST_INTERVAL = 0.15
MAX_RETRIES = 5


def get_settlement(client, slug):
    for attempt in range(MAX_RETRIES):
        try:
            return client.markets.settlement(slug).get("settlement")
        except NotFoundError:
            return None
        except RateLimitError:
            wait = 2**attempt
            print(f"  rate limited, backing off {wait}s")
            time.sleep(wait)
    raise SystemExit("Still rate limited after retries; rerun later to resume.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--markets", default=paths.data("markets.json"))
    parser.add_argument("--out", default=paths.data("settlements.json"))
    args = parser.parse_args()

    slugs = sorted(json.load(open(args.markets)))
    cache = {}
    if os.path.exists(args.out):
        cache = json.load(open(args.out))

    # A cached None means unsettled at fetch time, so it must be retried.
    todo = [s for s in slugs if cache.get(s) is None]
    print(f"{len(slugs)} markets, {len(cache)} cached, {len(todo)} to fetch")

    client = PolymarketUS()
    try:
        for i, slug in enumerate(todo, 1):
            cache[slug] = get_settlement(client, slug)
            if i % 25 == 0 or i == len(todo):
                with open(args.out, "w") as f:
                    json.dump(cache, f, indent=2)
                print(f"  {i}/{len(todo)} fetched")
            time.sleep(REQUEST_INTERVAL)
    finally:
        client.close()
        with open(args.out, "w") as f:
            json.dump(cache, f, indent=2)

    known = sum(1 for v in cache.values() if v is not None)
    print(f"Wrote {len(cache)} settlements ({known} settled, {len(cache)-known} unsettled)")


if __name__ == "__main__":
    main()
