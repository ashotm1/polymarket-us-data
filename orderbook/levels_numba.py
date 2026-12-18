"""The level columns of orderbook.levels, written for one message and compiled with Numba: the same numbers, computed
two ways from one function (`side_row`): over a whole book hour (`table_levels`, what the cache builder would call)
and on one message at a time (`message_levels`, what the trader calls).

Same definitions as orderbook.levels (see its docstring for each column), in the same order (levels.LEVEL_COLS, 20
columns: bid's ten, then ask's ten). The loop walks a side's levels best first, once:
  depth       the sum of all sizes
  depth_kc    the sum of sizes within k cents of the side's own best price, k in 1, 2, 5, 10
  walk_N      the cents from the best price to the level where the running size first reaches N (100, 1000)
  depth5c     the sum of sizes within 5c of the mid (NaN without a mid)
  10, 100     the first price with at least that many contracts resting
Each message's running size starts from zero. Today's NumPy code (levels.near_best) takes one running total over the
rows it is given and subtracts the message's start from it; over a whole busy hour that total reaches about 3.4e10
contracts, so a message's running size is off by about 4e-6, past EPS, and when a side's sizes add up to exactly 100 or
1,000 contracts the walk reads the next level, 1-2c too far. This is a latent error of whole-hour calls: the cache
builder (orderbook.cache) calls it 65,536 rows at a time, which keeps the total small, and the cache of 2026-12-15 holds
no such value; `levels.level_rows` over each whole hour of that day differs from this function in 142 values (6 hours,
the most in 06: 56, 15: 13), and decimal arithmetic agrees with this function on all 142 (tests/features/day_check.py).
This function has no such error, and it equals the NumPy code on every other value.

Measured on that hour (notes/architecture_review.md): 0.78 us a message over the whole hour (NumPy: 4.8-5.7) and 0.90 us
one message at a time from arrays (the NumPy code: 410-510 us, a one-row Arrow table per call).

Why a file of its own: derive.market_stats.stamp() hashes the code of orderbook/levels.py as a whole file, so any
function added there makes the next market_stats build a full one (25 min). The cache (orderbook.cache) and
levels.level_rows still use the NumPy code, so no stamp changes. Moving this function into levels.py and switching the
cache to it belongs to the bundled rebuild that the stamp change forces anyway.

The function is written for the constants in levels.py as they are (it names each depth, walk and real level out):
the asserts below stop an import if one changes.
"""
from collections.abc import Sequence

import numba as nb
import numpy as np
import pyarrow as pa
from numpy.typing import NDArray

from .levels import DEPTH_C, EPS, LEVEL_COLS, NEAR, REAL, WALK

assert DEPTH_C == (1, 2, 5, 10) and WALK == (100, 1000) and REAL == (10, 100), \
    "levels_numba.side_row names its depth, walk and real levels: change it with orderbook/levels.py"

PER_SIDE = len(LEVEL_COLS) // 2     # 10 columns a side
Matrix = NDArray[np.float64]


@nb.njit(cache=True)
def side_row(px, sz, lo, hi, mid, is_bid, out):
    """One side of one message: its levels are px[lo:hi] and sz[lo:hi], best first. Writes the side's ten columns to
    out[0:10]. `mid` is the message's mid (NaN when a side is empty), `is_bid` picks which side of it counts as near."""
    depth = d1 = d2 = d5 = d10 = near = cum = 0.0
    w100 = w1000 = r10 = r100 = np.nan
    if hi > lo:
        best = px[lo]
        for j in range(lo, hi):
            p, s = px[j], sz[j]
            depth += s
            dist = abs(p - best) * 100
            if dist <= 1 + EPS:
                d1 += s
            if dist <= 2 + EPS:
                d2 += s
            if dist <= 5 + EPS:
                d5 += s
            if dist <= 10 + EPS:
                d10 += s
            cum += s
            if np.isnan(w100) and cum >= 100 - EPS:
                w100 = np.rint(dist * 100.0) / 100.0
            if np.isnan(w1000) and cum >= 1000 - EPS:
                w1000 = np.rint(dist * 100.0) / 100.0
            if (p >= mid - NEAR - EPS) if is_bid else (p <= mid + NEAR + EPS):
                near += s
            if np.isnan(r10) and s >= 10:
                r10 = p
            if np.isnan(r100) and s >= 100:
                r100 = p
    out[0], out[1], out[2], out[3], out[4] = depth, d1, d2, d5, d10
    out[5], out[6] = w100, w1000
    out[7] = np.nan if np.isnan(mid) else near
    out[8], out[9] = r10, r100


@nb.njit(cache=True)
def message_row(bpx, bsz, apx, asz, best_bid, best_ask, out):
    """One message's 20 columns into out, from its bid and ask levels (best first) and its best prices (NaN for an
    empty side)."""
    mid = (best_bid + best_ask) / 2
    side_row(bpx, bsz, 0, len(bpx), mid, True, out[:10])
    side_row(apx, asz, 0, len(apx), mid, False, out[10:])


@nb.njit(cache=True)
def table_row_loop(bpx, bsz, boff, apx, asz, aoff, best_bid, best_ask, out):
    """Every message of a table: message i's bid levels are bpx[boff[i]:boff[i+1]] (the flat values and offsets of an
    Arrow list column), likewise ask. One row of out each."""
    for i in range(len(best_bid)):
        mid = (best_bid[i] + best_ask[i]) / 2
        side_row(bpx, bsz, boff[i], boff[i + 1], mid, True, out[i, :10])
        side_row(apx, asz, aoff[i], aoff[i + 1], mid, False, out[i, 10:])


def message_levels(bid_px: Sequence[float], bid_sz: Sequence[float], ask_px: Sequence[float], ask_sz: Sequence[float],
                   best_bid: float, best_ask: float) -> list[float]:
    """The 20 level values (levels.LEVEL_COLS order) of one message given as Python lists, best level first: what the
    trader calls on each book message."""
    out = np.empty(2 * PER_SIDE)
    message_row(np.asarray(bid_px, float), np.asarray(bid_sz, float), np.asarray(ask_px, float),
                np.asarray(ask_sz, float), best_bid, best_ask, out)
    values: list[float] = out.tolist()
    return values


def flat_levels(column: pa.ChunkedArray) -> tuple[Matrix, NDArray[np.int32]]:
    """(flat values, offsets) of a list column: message i's levels are values[offsets[i]:offsets[i + 1]]."""
    c = column.combine_chunks()
    if c.null_count:
        raise ValueError(f"{c.null_count} messages have no level list (the Parquet tables hold an empty list)")
    return (np.asarray(c.values.to_numpy(zero_copy_only=False), float), np.asarray(c.offsets.to_numpy(), np.int32))


def table_levels(t: pa.Table) -> Matrix:
    """The 20 level values of every row of an Arrow table with levels.BOOK_COLS' columns (bid_px, bid_sz, ask_px,
    ask_sz, best_bid, best_ask), as an (n, 20) array in levels.LEVEL_COLS order. Rows are independent of each other."""
    bpx, boff = flat_levels(t.column("bid_px"))
    bsz, boff_sz = flat_levels(t.column("bid_sz"))
    apx, aoff = flat_levels(t.column("ask_px"))
    asz, aoff_sz = flat_levels(t.column("ask_sz"))
    if not (np.array_equal(boff, boff_sz) and np.array_equal(aoff, aoff_sz)):
        raise ValueError("a side's price list and size list differ in length")
    best_bid = np.asarray(t.column("best_bid").to_numpy(), float)
    best_ask = np.asarray(t.column("best_ask").to_numpy(), float)
    out = np.empty((t.num_rows, 2 * PER_SIDE))
    table_row_loop(bpx, bsz, boff, apx, asz, aoff, best_bid, best_ask, out)
    return out
