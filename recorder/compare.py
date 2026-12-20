"""Two recordings of the same hours side by side: the laptop's and a server's copy (from deploy.pull), hour by hour.

    python -m recorder.compare HOST [--from YYYY-MM-DD] [--to YYYY-MM-DD]

A is the laptop's recording: data/raw, with its websocket hours in Parquet in data/derived/ws (built by the
watcher). B is the server's copy in data/servers/HOST/raw; its websocket hours are first built into
data/servers/HOST/derived/ws by the same builder (ws_to_parquet: only hours missing or older than their raw files,
3 workers, each hour about as long as the watcher takes). Compared: the finished hours B holds that A has built.

Per hour and source (trades, book, scores), a message is matched by what the exchange stamps on it: a trade by its
id, a book message by (market, transactTime), a score line by (event, updatedAt, score, period); messages sharing a
key are paired in arrival order. Columns:
- n_a, n_b: the messages each holds.
- only_a, only_b: messages of the markets both hold that one recording lacks (a recorder down, a connection
  dropped, a market subscribed later).
- mkts_both, mkts_only_a, mkts_only_b: markets (events, for scores) with messages in both or in one only. Each
  recorder picks its markets from the league list it read at its start, so two recorders started on either side
  of the weekly rebuild of that list can differ in scope: those markets count here, not in only_a and only_b.
- lag_ms: the median of B's arrival time minus A's over matched messages: which machine heard first, and by how
  much. It includes the offset between the two clocks: the server's is kept by NTP to milliseconds, the laptop's is
  not measured here (`w32tm /stripchart /computer:time.windows.com /dataonly /samples:5` shows it), so a lag
  smaller than that offset says nothing about the network.

The rows go to data/servers/HOST/compare.csv; totals per source are printed.
"""
import argparse
import json
import os
from datetime import datetime, timezone
from functools import partial
from multiprocessing import Pool
from typing import Any

import pandas as pd

from recorder.storage import gzip_members
from recorder.ws_to_parquet import build, hours, raw_hours
from runtime import ROOT

WORKERS = 3
A_RAW = os.path.join(ROOT, "data", "raw")
A_WS = os.path.join(ROOT, "data", "derived", "ws")


def server_dirs(host: str) -> tuple[str, str]:
    """(raw, ws Parquet) folders of a server's copy."""
    base = os.path.join(ROOT, "data", "servers", host)
    return os.path.join(base, "raw"), os.path.join(base, "derived", "ws")


def pair(a: pd.DataFrame, b: pd.DataFrame, key: list[str], market: str) -> dict[str, Any]:
    """One source's counts and lag for one hour. a and b hold the key columns, the market column and recv."""
    ma, mb = set(a[market].dropna()), set(b[market].dropna())
    both = ma & mb
    sides = []
    for d in (a, b):
        d = d[d[market].isin(both)].dropna(subset=key).sort_values("recv", kind="stable")
        sides.append(d.assign(k=d.groupby(key).cumcount()))
    m = sides[0].merge(sides[1], on=key + ["k"], how="outer", suffixes=("_a", "_b"), indicator=True)
    matched = m[m["_merge"] == "both"]
    lag = float((matched["recv_b"] - matched["recv_a"]).median() * 1000) if len(matched) else float("nan")
    return {"n_a": len(a), "n_b": len(b), "only_a": int((m["_merge"] == "left_only").sum()),
            "only_b": int((m["_merge"] == "right_only").sum()), "mkts_both": len(both),
            "mkts_only_a": len(ma - mb), "mkts_only_b": len(mb - ma), "lag_ms": lag}


def score_lines(path: str) -> pd.DataFrame:
    """The state lines of a score hour file: slug, updated, score, period, recv (empty if there is no file)."""
    rows = []
    if os.path.exists(path):
        for content, _ in gzip_members(path):
            for line in content.splitlines():
                try:
                    r = json.loads(line)
                except ValueError:       # the cut-off end of a member written as the recorder stopped
                    continue
                if r.get("kind") == "state":
                    rows.append((r.get("slug"), (r.get("eventState") or {}).get("updatedAt", ""),
                                 r.get("score"), r.get("period"), r["recv"]))
    return pd.DataFrame(rows, columns=["slug", "updated", "score", "period", "recv"])


def compare_hour(hour: tuple[str, str], host: str) -> list[dict[str, Any]]:
    date, hh = hour
    b_raw, b_ws = server_dirs(host)
    out = []
    for source, columns, key in (("trades", ["slug", "id", "recv"], ["id"]),
                                 ("book", ["slug", "time", "recv"], ["slug", "time"])):
        a, b = (pd.read_parquet(os.path.join(ws, source, date, f"{hh}.parquet"), columns=columns)
                for ws in (A_WS, b_ws))
        out.append({"hour": f"{date} {hh}", "source": source, **pair(a, b, key, "slug")})
    a, b = (score_lines(os.path.join(raw, "scores", date, f"{hh}.jsonl.gz")) for raw in (A_RAW, b_raw))
    out.append({"hour": f"{date} {hh}", "source": "scores",
                **pair(a, b, ["slug", "updated", "score", "period"], "slug")})
    return out


def main() -> None:
    ap = argparse.ArgumentParser(description=(__doc__ or "").split("\n")[0])
    ap.add_argument("host", help="the server's name, as given to deploy.pull")
    ap.add_argument("--from", dest="start", default="0000-00-00", help="first UTC date (YYYY-MM-DD)")
    ap.add_argument("--to", dest="end", default="9999-99-99", help="last UTC date (YYYY-MM-DD)")
    a = ap.parse_args()
    b_raw, b_ws = server_dirs(a.host)

    todo = [h for h in hours(False, raw=os.path.join(b_raw, "ws"), out=b_ws) if a.start <= h[0] <= a.end]
    if todo:
        print(f"building {len(todo)} hours of the server's copy into {b_ws}", flush=True)
        with Pool(WORKERS) as pool:
            for line in pool.imap_unordered(partial(build, out=b_ws), todo):
                print(line, flush=True)

    current = datetime.now(timezone.utc).strftime("%Y-%m-%d %H")
    held = sorted(h for h in raw_hours(os.path.join(b_raw, "ws")) if a.start <= h[0] <= a.end and " ".join(h) < current)
    both = [h for h in held if all(os.path.exists(os.path.join(A_WS, c, h[0], f"{h[1]}.parquet"))
                                   for c in ("trades", "book"))]
    print(f"{len(both)} hours to compare ({len(held) - len(both)} more held by the server but not built on the laptop)",
          flush=True)
    if not both:
        return
    with Pool(WORKERS) as pool:
        rows = [r for rs in pool.imap(partial(compare_hour, host=a.host), both) for r in rs]
    df = pd.DataFrame(rows)
    path = os.path.join(os.path.dirname(b_raw), "compare.csv")
    df.to_csv(path, index=False)
    totals = df.groupby("source").agg(n_a=("n_a", "sum"), n_b=("n_b", "sum"), only_a=("only_a", "sum"),
                                      only_b=("only_b", "sum"), lag_ms=("lag_ms", "median"))
    print(totals.to_string())
    worst = df[(df["only_a"] > 0) | (df["only_b"] > 0)].sort_values("only_a", ascending=False)
    if len(worst):
        print(f"\nhours where one recording lacks messages ({len(worst)}), the most first:")
        print(worst.head(10).to_string(index=False))
    print(f"\nrows in {path}")


if __name__ == "__main__":
    main()
