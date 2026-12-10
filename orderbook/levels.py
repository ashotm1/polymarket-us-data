"""The level columns of a book message: numbers that sum up its depth lists (bid_px/bid_sz, ask_px/ask_sz, best
first). Each depends only on its own message, so any split of the rows gives the same values.

Per side (bid, ask):
  <side>_depth              contracts over all the side's levels
  <side>_depth_{1,2,5,10}c  contracts within k cents of the side's own best price (the best level included, so a tiny
                            order at the top counts as it rests)
  <side>_walk_{100,1000}    cents from the best price to the level where the cumulative size first reaches N (how far
                            a market order of N contracts would move the price); NaN when the whole side holds less
  <side>_depth5c            contracts within NEAR (5c) of the mid; NaN without a mid
  <side>10, <side>100       the first price, best first, with at least 10 / 100 contracts resting (a real level)

The three functions moved unchanged from derive/book_levels.py on 2026-12-10.
"""
import inspect
import textwrap

import numpy as np
import pyarrow as pa

from runtime.codehash import source_hash

EPS = 1e-6
NAN = np.nan
REAL = (10, 100)             # contracts a real level needs
NEAR = 0.05                  # depth counted within this of the mid
DEPTH_C = (1, 2, 5, 10)      # c from the side's own best price: the depth columns of the moments
WALK = (100, 1000)           # contracts: how many cents an order this size walks from the best price
BOOK_COLS = ["time", "slug", "state", "best_bid", "best_ask", "bid_qty", "ask_qty", "bid_px", "bid_sz", "ask_px",
             "ask_sz", "open_interest", "shares_traded"]        # what level_rows and its readers take from an hour file
BASE = ["t", "best_bid", "best_ask", "bid_qty", "ask_qty", "oi", "traded"]
LEVEL_COLS = [f"{s}{c}" for s in ("bid", "ask") for c in (
    "_depth", *(f"_depth_{k}c" for k in DEPTH_C), *(f"_walk_{n}" for n in WALK), "_depth5c", *(str(n) for n in REAL))]
FRAME_COLS = BASE + LEVEL_COLS     # a loaded message's columns (read.load_book adds flo and fhi)


def near_best(par, px, sz, n, side):
    """Per message, from its levels (best first): contracts within k cents of the side's own best price for k in
    DEPTH_C (the best level included, so a tiny order at the top counts as it rests), and the cents from the best
    price to the level where the cumulative size first reaches N, for N in WALK (how far a market order of N
    contracts would move the price; NaN when the whole side holds less)."""
    out = {}
    first = np.r_[True, par[1:] != par[:-1]] if len(par) else np.zeros(0, bool)
    starts = np.flatnonzero(first)
    grp = np.cumsum(first) - 1
    best = np.full(n, NAN)
    best[par[starts]] = px[starts]
    dist = np.abs(px - best[par]) * 100 if len(par) else np.zeros(0)
    for k in DEPTH_C:
        out[f"{side}_depth_{k}c"] = np.bincount(par, weights=sz * (dist <= k + EPS), minlength=n)
    cum = np.cumsum(sz)
    within = cum - (cum[starts] - sz[starts])[grp] if len(par) else cum
    for need in WALK:
        idx = np.flatnonzero(within >= need - EPS)
        p = par[idx]
        hit = idx[np.r_[True, p[1:] != p[:-1]]] if len(idx) else idx
        v = np.full(n, NAN)
        v[par[hit]] = np.round(dist[hit], 2)
        out[f"{side}_walk_{need}"] = v
    return out


def level_columns(t, side, mid, n):
    """Per message: depth over all levels, depth within NEAR of the mid, the first price (best first) with
    at least each REAL contracts resting, and the near_best columns."""
    pxc, szc = t.column(f"{side}_px").combine_chunks(), t.column(f"{side}_sz").combine_chunks()
    par = pxc.value_parent_indices().to_numpy()
    px = np.asarray(pxc.flatten().to_numpy(zero_copy_only=False), float)
    sz = np.asarray(szc.flatten().to_numpy(zero_copy_only=False), float)
    out = {f"{side}_depth": np.bincount(par, weights=sz, minlength=n)}
    out.update(near_best(par, px, sz, n, side))
    near = (px >= mid[par] - NEAR - EPS) if side == "bid" else (px <= mid[par] + NEAR + EPS)
    d5 = np.bincount(par, weights=sz * near, minlength=n)
    out[f"{side}_depth5c"] = np.where(np.isnan(mid), NAN, d5)
    for need in REAL:
        idx = np.flatnonzero(sz >= need)
        p = par[idx]
        first = idx[np.r_[True, p[1:] != p[:-1]]] if len(idx) else idx
        v = np.full(n, NAN)
        v[par[first]] = px[first]
        out[f"{side}{need}"] = v
    return out


def level_rows(t):
    """book_hour's columns for an Arrow table of OPEN book messages (BOOK_COLS), as {name: array}, slug
    left out. Every column depends only on its own message, so any split of the rows gives the same values."""
    n = t.num_rows
    col = lambda c: np.asarray(t.column(c).to_numpy(), float)
    tm = t.column("time").combine_chunks()
    unit = {"s": 1, "ms": 1e3, "us": 1e6, "ns": 1e9}[tm.type.unit]
    d = {"t": tm.cast(pa.int64()).to_numpy() / unit,
         "best_bid": col("best_bid"), "best_ask": col("best_ask"), "bid_qty": col("bid_qty"),
         "ask_qty": col("ask_qty"), "oi": col("open_interest"), "traded": col("shares_traded")}
    mid = (d["best_bid"] + d["best_ask"]) / 2
    d.update(level_columns(t, "bid", mid, n))
    d.update(level_columns(t, "ask", mid, n))
    return d


def stamp():
    """Hash of the code that makes a row's level values (docstrings and comments left out) and the constants it
    uses. It names functions, not files, so moving them to another module keeps it."""
    consts = "".join(f"{c}={globals()[c]!r}\n" for c in ("BOOK_COLS", "EPS", "NEAR", "REAL", "DEPTH_C", "WALK"))
    return source_hash([textwrap.dedent(inspect.getsource(f)) for f in (level_rows, level_columns, near_best)]
                       + [f"CONSTS = {consts!r}\n"])
