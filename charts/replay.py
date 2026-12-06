"""Replay pages: a market's order book and trades as they happened, opened frozen at one moment.

A case is one market and one moment (an entry of the user's, or a moment a rule picked). Its data, from shortly
before the match to its end:
- every book message (the exchange's `time`, not our arrival time `recv`, which adds network delay): its top
  LEVELS levels on each side, best first, in YES terms (the page flips them to the player in focus). A message
  repeating an unchanged book carries the time of the book's last change, so one that arrived more than REPEAT_S
  after its time is dropped. The feed sends at most one message per market about every 100 ms, so changes inside
  100 ms arrive merged;
- every fill of the market from the fills table (data/derived/fills, the exchange's tape with the taker side:
  1 the taker bought YES, -1 bought NO, 0 unknown), which the websocket's trade stream only partly carries;
- the stretches no book file covers (recorder down), drawn as gaps;
- what the caller adds: the score lines and markers (the user's own fills).

The page (charts/replay_page.html, written beside the cases) opens at the moment with everything after it hidden,
replays the book at any speed, and saves the user's notes in the browser with an export to CSV.

Numbers are packed as integers to keep a case's file small (a match is tens of thousands of messages): times in
ms from the case's t0, prices in tenths of a cent (YES price x 1000), sizes in hundredths of a contract.
"""
import glob
import json
import os
from datetime import datetime, timezone
from typing import Any

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from charts.pick import DATA
from charts.sources import book_spans, uncovered

LEVELS = 10          # book levels kept per side
REPEAT_S = 60.0      # a message arriving later than this after its time repeats an unchanged book
TEMPLATE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "replay_page.html")


def px(v: float) -> int:
    """A price to tenths of a cent (0.425 -> 425)."""
    return int(round(v * 1000))


def sz(v: float) -> int:
    """A size to hundredths of a contract."""
    return int(round(v * 100))


def book_messages(slug: str, t0: float, t1: float, data: str = DATA) -> tuple[list[list[Any]], list[list[float]]]:
    """Every book message of `slug` with its time in [t0, t1] (unix s): [time s, bid prices, bid sizes, ask prices,
    ask sizes], best first, packed; and the recorder gaps over [t0, t1] as [from, to] unix s."""
    spans = book_spans(data, t0, t1)
    tables = []
    for path, _, _ in spans:
        t = pq.read_table(path, columns=["time", "recv", "bid_px", "bid_sz", "ask_px", "ask_sz"],
                          filters=[("slug", "==", slug)])
        if t.num_rows:
            tables.append(t)
    gaps = [[a, b] for a, b, _ in uncovered([(lo, hi) for _, lo, hi in spans], t0, t1)]
    if not tables:
        return [], gaps
    t = pa.concat_tables(tables)
    secs = pc.cast(t["time"], pa.int64()).to_numpy() / 1e6
    recv = t["recv"].to_numpy()
    keep = (secs >= t0) & (secs <= t1) & (recv - secs <= REPEAT_S)
    order = np.argsort(secs, kind="stable")
    order = order[keep[order]]
    cols = {k: pc.list_slice(t[k], 0, LEVELS).to_pylist() for k in ("bid_px", "bid_sz", "ask_px", "ask_sz")}
    out = []
    for i in order:
        out.append([float(secs[i]),
                    [px(v) for v in cols["bid_px"][i] or []], [sz(v) for v in cols["bid_sz"][i] or []],
                    [px(v) for v in cols["ask_px"][i] or []], [sz(v) for v in cols["ask_sz"][i] or []]])
    return out, gaps


def fills(slug: str, t0: float, t1: float, data: str = DATA) -> list[list[Any]]:
    """Every fill of `slug` with its time in [t0, t1]: [time s, YES price, qty, taker, on the websocket (bool), the
    taker's intent ("" when not on the websocket)], in the tape's order (fills of one sweep share a time), from the
    business-day files around the span (a business day runs from 17:00 New York the day before). The app's trade
    ticker shows only the websocket's fills (memory: 1 of 1 hidden fills checked showed no tick)."""
    days = {datetime.fromtimestamp(x, timezone.utc).strftime("%Y-%m-%d") for x in np.arange(t0 - 86400, t1 + 2 * 86400, 86400)}
    out = []
    for path in sorted(glob.glob(os.path.join(data, "derived", "fills", "*.parquet"))):
        if os.path.basename(path)[:10] not in days:
            continue
        t = pq.read_table(path, columns=["t", "price", "qty", "taker", "in_ws", "taker_intent"],
                          filters=[("slug", "==", slug)])
        for r in t.to_pylist():
            if t0 <= r["t"] <= t1:
                out.append([float(r["t"]), r["price"], r["qty"], int(r["taker"]), bool(r["in_ws"]),
                            r["taker_intent"] or ""])
    return sorted(out, key=lambda f: f[0])


def pack(case: dict[str, Any]) -> dict[str, Any]:
    """Times to ms from t0 and numbers to integers. The case holds t0 and moment (unix s), and lists book
    ([t, bid px, bid sz, ask px, ask sz], prices already packed), fills ([t, price, qty, taker, on the websocket,
    taker intent]), score ([t, line, step, next server: 1 YES, 0 NO, None]), marks ([t, YES price, qty, kind, role,
    entry]) and gaps."""
    t0 = case["t0"]

    def ms(x: float) -> int:
        return int(round((x - t0) * 1000))
    out = {k: v for k, v in case.items() if k not in ("book", "fills", "score", "marks", "gaps")}
    out["moment_ms"] = ms(case["moment"])
    out["book"] = [[ms(m[0])] + m[1:] for m in case["book"]]
    out["fills"] = [[ms(f[0]), px(f[1]), sz(f[2]), f[3], int(f[4]), f[5]] for f in case["fills"]]
    out["score"] = [[ms(s[0])] + list(s[1:]) for s in case["score"]]
    out["marks"] = [[ms(m[0]), px(m[1]), sz(m[2])] + list(m[3:]) for m in case["marks"]]
    out["gaps"] = [[ms(a), ms(b)] for a, b in case["gaps"]]
    ends = [x[0] for k in ("book", "fills", "score") for x in out[k]]
    out["end_ms"] = max(ends + [out["moment_ms"]])
    out["start_ms"] = min(ends + [out["moment_ms"]])
    return out


def write(out_dir: str, batch: str, cases: list[dict[str, Any]]) -> str:
    """Write each case to out_dir/cases/<id>.js and the page to out_dir/index.html; returns the page's path.
    Each case file sets window.CASEDATA[id], so the page loads one case at a time from file:// (a browser will
    not fetch a JSON file there)."""
    os.makedirs(os.path.join(out_dir, "cases"), exist_ok=True)
    listing = []
    for c in cases:
        p = pack(c)
        with open(os.path.join(out_dir, "cases", f"{p['id']}.js"), "w", encoding="utf-8") as f:
            f.write("window.CASEDATA=window.CASEDATA||{};window.CASEDATA[%s]=" % json.dumps(p["id"]))
            json.dump(p, f, separators=(",", ":"))
            f.write(";\n")
        listing.append({"id": p["id"], "label": p.get("label", p["id"])})
    with open(TEMPLATE, encoding="utf-8") as f:
        page = f.read()
    page = page.replace("/*CASES*/[]", json.dumps(listing)).replace("/*BATCH*/\"\"", json.dumps(batch))
    path = os.path.join(out_dir, "index.html")
    with open(path, "w", encoding="utf-8") as f:
        f.write(page)
    return path
