"""Settlements: one row per market with the YES side's result, from the market list and the exchange's daily
market report.

    python -m derive.results              # build, with the checks
    python -m derive.results --no-check   # skip the score-feed check (~30 s)

Sources:
  data/derived/markets.csv   result_yes of every closed market in the market list (derive/markets.py), up to
                             its last download.
  data/raw/daily_market_report   one file per business day (fetch/fetch_exchange_reports.py), one row per
                             market. A market's Settlement Price on a report dated on or after its maturity
                             date is its settlement; before maturity the column holds marks (0.01, 0.99),
                             not settlements, so those rows are skipped. The last such report counts.
  data/updown/derived/windows.parquet   the Bitcoin up/down markets' own settlements (derive/updown.py), which
                             replace the report's: these markets mature at 17:00 New York time at the latest, the
                             report's own hour, and the last report of a 1d window (and of a day's last 5m, 15m and 1h
                             windows) shows a mark, not the settlement: none of 67 1d results from it was 0 or 1
                             (2026-12-24).
Where both of the first two have a market the report is kept: it is the exchange's own record, and it covers days the market
list has not been downloaded for. Combos (crossd-, parlays: 91% of the report's settled markets) are left
out; the raw reports keep them.

Agreement where both sources have a clean result (build of 2026-11-15): match winners (aec-) 99.75% of
8,261, 3-way match markets (atc-) 99.64%, props (asc-, astatc-) about 98.3%.

Values: 1 YES won, 0 NO won, 0.5 cancelled, another fraction a settlement at the last fair price. `clean`
marks 0 and 1. Output data/derived/results.parquet: slug, result_yes, clean, source ("report",
"markets" or "updown"), report_date (the business date of the report it came from).

Checks printed: agreement with markets.csv where both have a clean result, and for tennis match winners
with the score feed's final score (who won more sets).
"""
import argparse
import os
import time
from multiprocessing import Pool

import numpy as np
import pandas as pd

from derive import data, write_parquet
from derive.tennis_scores import build_scores
from derive.updown import WINDOWS
from polymarket.updown import PREFIXES

REPORTS = data("raw", "daily_market_report")
MARKETS = data("derived", "markets.csv")
OUT = data("derived", "results.parquet")
COLS = ["Business Date", "Symbol", "Maturity Date", "Settlement Price"]
SKIP = ("crossd-",)      # combos
WORKERS = 2


def log(msg):
    print(f"[{time.strftime('%H:%M:%S')}] {msg}", flush=True)


def report_file(path):
    """The rows of one daily report dated on or after the market's maturity."""
    keep = []
    for ch in pd.read_csv(path, usecols=COLS, chunksize=500_000,
                          dtype={"Symbol": str, "Business Date": str, "Maturity Date": str}):
        ch = ch.dropna(subset=["Symbol", "Settlement Price"])
        keep.append(ch[(ch["Maturity Date"] <= ch["Business Date"]) & ~ch.Symbol.str.startswith(SKIP)])
    return pd.concat(keep, ignore_index=True)


def from_reports(workers):
    idx = pd.read_csv(os.path.join(REPORTS, "index.csv"), dtype={"day": str})
    idx = idx.sort_values("last_modified").groupby("day").tail(1).sort_values("day")
    with Pool(workers) as pool:
        d = pd.concat(pool.map(report_file, [os.path.join(REPORTS, f) for f in idx.file]), ignore_index=True)
    d = d.sort_values("Business Date", kind="stable").groupby("Symbol").tail(1)
    r = pd.DataFrame({"slug": d.Symbol.to_numpy(), "result_yes": d["Settlement Price"].astype(float).to_numpy(),
                      "report_date": d["Business Date"].to_numpy()})
    return r, idx.day.min(), idx.day.max(), len(idx)


def feed_check(r, workers):
    """Share of tennis match winners whose clean result matches the score feed's final score."""
    pts, _ = build_scores(workers=workers)
    end = pts[pts.step == "end"].groupby("ev").tail(1)
    end = end[end.sets_y != end.sets_n]
    fe = pd.DataFrame({"slug": "aec-" + end.ev, "feed_yes": (end.sets_y > end.sets_n).astype(float)})
    fe = fe.merge(r[r.clean], on="slug")
    return len(fe), float(np.mean(fe.result_yes == fe.feed_yes)) if len(fe) else np.nan


def with_windows(out, path=WINDOWS):
    """The up/down markets' rows replaced by their own settlements, once those are built."""
    if not os.path.exists(path):
        return out
    w = pd.read_parquet(path, columns=["slug", "result_yes"]).dropna(subset=["result_yes"])
    return pd.concat([out[~out.slug.str.startswith(PREFIXES)], w.assign(source="updown", report_date=None)],
                     ignore_index=True)


def build(workers=WORKERS, check=True):
    t0 = time.time()
    r, d0, d1, n = from_reports(workers)
    log(f"daily reports {d0}..{d1} ({n} files): {len(r):,} settled markets ({time.time() - t0:.0f} s)")
    m = pd.read_csv(MARKETS, usecols=["slug", "result_yes"]).dropna(subset=["result_yes"])
    both = m.merge(r, on="slug", suffixes=("_list", ""))
    both = both[both.result_yes_list.isin([0.0, 1.0]) & both.result_yes.isin([0.0, 1.0])]
    log(f"reports vs markets.csv: {len(both):,} markets with a clean result in both, agree "
        f"{np.mean(both.result_yes == both.result_yes_list):.2%}")
    out = pd.concat([r.assign(source="report"),
                     m[~m.slug.isin(r.slug)].assign(source="markets", report_date=None)], ignore_index=True)
    out = with_windows(out)
    out["clean"] = out.result_yes.isin([0.0, 1.0])
    out = out[["slug", "result_yes", "clean", "source", "report_date"]]
    if check:
        k, agree = feed_check(out, workers)
        log(f"vs the score feed's final score (tennis match winners): {k:,} markets, agree {agree:.2%}")
    write_parquet(out, OUT)
    log(f"results: {len(out):,} markets ({out.source.value_counts().to_dict()}), clean {out.clean.mean():.1%}; "
        f"{time.time() - t0:.0f} s")
    return out


def main():
    ap = argparse.ArgumentParser(description=(__doc__ or "").split("\n")[0])
    ap.add_argument("--no-check", action="store_true", help="skip the score-feed check")
    build(check=not ap.parse_args().no_check)


if __name__ == "__main__":
    main()
