"""One row per match winner that fetch/fetch_market_info.py saved: the markets.csv columns (derive/markets.py's
row) from the market's latest save, plus the fee coefficient from its first save.

    python -m derive.market_info

The API shows a market's fee coefficient as it is on the day it is read, rewriting old markets, so the first
save, taken within about a day of the market's close, is the value it traded at (unless θ changed that very
day; derive/fees.py holds the dated schedule). Status, result and teams come from the latest save, which is
the resolved one once the market has settled.

Output data/derived/market_info.parquet: COLUMNS of derive/markets.py, fee_coefficient_first (θ at the first
save) and fee_read_at (that save's time, UTC seconds).
"""
import glob
import gzip
import json
import os

import pandas as pd

from derive import data, write_parquet
from derive.markets import COLUMNS, row

RAW = data("raw", "market_info")
OUT = data("derived", "market_info.parquet")


def build():
    first: dict[str, dict] = {}
    latest: dict[str, dict] = {}
    for path in sorted(glob.glob(os.path.join(RAW, "*.jsonl.gz"))):
        try:
            for line in gzip.open(path, "rt"):
                try:
                    d = json.loads(line)
                except ValueError:
                    continue
                s = d["slug"]
                if s not in first or d["recv"] < first[s]["recv"]:
                    first[s] = d
                if s not in latest or d["recv"] >= latest[s]["recv"]:
                    latest[s] = d
        except (EOFError, OSError):             # a file still being written ends mid-member
            continue
    rows = [row(latest[s]["market"]) + [first[s]["market"].get("feeCoefficient"), first[s]["recv"]] for s in latest]
    t = pd.DataFrame(rows, columns=COLUMNS + ["fee_coefficient_first", "fee_read_at"])
    t["fee_coefficient_first"] = pd.to_numeric(t.fee_coefficient_first, errors="coerce")
    write_parquet(t, OUT)
    print(f"market_info: {len(t):,} markets", flush=True)
    return t


if __name__ == "__main__":
    build()
