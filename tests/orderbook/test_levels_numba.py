"""orderbook.levels_numba: the level columns of one message, equal to orderbook.levels.level_rows on random books, and right
(by decimal arithmetic) where a whole-hour NumPy call is off by its running total."""
import math
import random
from decimal import Decimal

import numpy as np
import pandas as pd
import pyarrow as pa
import pytest

from orderbook import levels
from orderbook.levels_numba import flat_levels, message_levels, table_levels

NAN = math.nan


def book_table(msgs: list[tuple[list[float], list[float], list[float], list[float]]]) -> pa.Table:
    """An Arrow table of OPEN messages (levels.BOOK_COLS) from (bid prices, bid sizes, ask prices, ask sizes), best first."""
    n = len(msgs)
    first = lambda xs: xs[0] if xs else None
    lists = lambda k: pa.array([m[k] for m in msgs], pa.list_(pa.float64()))
    return pa.table({
        "time": pa.array([pd.Timestamp(1.8e9 + i, unit="s") for i in range(n)], pa.timestamp("us")),
        "slug": ["m"] * n, "state": ["OPEN"] * n,
        "best_bid": pa.array([first(m[0]) for m in msgs], pa.float64()),
        "best_ask": pa.array([first(m[2]) for m in msgs], pa.float64()),
        "bid_qty": pa.array([first(m[1]) for m in msgs], pa.float64()),
        "ask_qty": pa.array([first(m[3]) for m in msgs], pa.float64()),
        "bid_px": lists(0), "bid_sz": lists(1), "ask_px": lists(2), "ask_sz": lists(3),
        "open_interest": [1.0] * n, "shares_traded": [1.0] * n})


def numpy_levels(t: pa.Table) -> np.ndarray:
    rows = levels.level_rows(t)
    return np.column_stack([rows[c] for c in levels.LEVEL_COLS])


def random_side(rng: random.Random, start: float, step: int) -> tuple[list[float], list[float]]:
    px, sz = [], []
    p = round(start, 2)
    for _ in range(rng.choice([0, 1, 2, 3, 5, 8, 12, 20])):
        px.append(p)
        sz.append(rng.choice([rng.randint(1, 400) * 1.0, round(rng.uniform(0.01, 300), 2), 100.0, 1000.0, 10.0, 9.99]))
        p = round(p + step * rng.choice([0.01, 0.01, 0.02, 0.05, 0.1]), 2)
        if not 0.0 < p < 1.0:
            break
    return px, sz


def random_book(seed: int, n: int = 400) -> pa.Table:
    rng = random.Random(seed)
    msgs = []
    for _ in range(n):
        mid = rng.randint(5, 95)
        bp, bs = random_side(rng, mid / 100 - 0.01, -1)
        ap, az = random_side(rng, mid / 100 + 0.01, 1)
        msgs.append((bp, bs, ap, az))
    return book_table(msgs)


def test_equals_the_numpy_code_on_random_books() -> None:
    checked = 0
    for seed in range(8):
        t = random_book(seed)
        want, have = numpy_levels(t), table_levels(t)
        assert have.shape == want.shape == (t.num_rows, 20)
        # the NumPy code adds one running total over the table and subtracts: its sums differ from a message's own in the
        # last bits, never by a cent
        np.testing.assert_allclose(have, want, rtol=1e-12, atol=1e-9, equal_nan=True)
        assert np.array_equal(np.isnan(have), np.isnan(want))
        checked += t.num_rows
    assert checked == 3200


def test_one_message_at_a_time_equals_the_table_row() -> None:
    t = random_book(99, n=300)
    have = table_levels(t)
    cols = {k: t.column(k).to_pylist() for k in ("bid_px", "bid_sz", "ask_px", "ask_sz", "best_bid", "best_ask")}
    for i in range(t.num_rows):
        bb, ba = cols["best_bid"][i], cols["best_ask"][i]
        one = message_levels(cols["bid_px"][i], cols["bid_sz"][i], cols["ask_px"][i], cols["ask_sz"][i],
                             NAN if bb is None else bb, NAN if ba is None else ba)
        assert np.array_equal(np.array(one), have[i], equal_nan=True), i


def test_a_known_message() -> None:
    # bids 0.50 x 40, 0.49 x 70, 0.47 x 900; asks 0.52 x 5, 0.53 x 200
    got = dict(zip(levels.LEVEL_COLS, message_levels([0.50, 0.49, 0.47], [40, 70, 900], [0.52, 0.53], [5, 200], 0.50, 0.52)))
    assert got["bid_depth"] == 1010.0 and got["bid_depth_1c"] == 110.0 and got["bid_depth_2c"] == 110.0
    assert got["bid_depth_5c"] == 1010.0 and got["bid_depth_10c"] == 1010.0
    assert got["bid_walk_100"] == 1.0 and got["bid_walk_1000"] == 3.0     # 110 at 1c; 1,010 at 3c
    assert got["bid_depth5c"] == 1010.0                                   # mid 0.51: everything is within 5c of it
    assert got["bid10"] == 0.50 and got["bid100"] == 0.47                 # first level with 10 contracts, with 100
    assert got["ask_depth"] == 205.0 and got["ask_walk_100"] == 1.0 and math.isnan(got["ask_walk_1000"])
    assert got["ask10"] == 0.53 and got["ask100"] == 0.53                 # 5 contracts is not a real level


def test_an_empty_side_has_zero_depth_and_no_mid() -> None:
    got = dict(zip(levels.LEVEL_COLS, message_levels([0.50], [10], [], [], 0.50, NAN)))
    assert got["ask_depth"] == 0.0 and math.isnan(got["ask10"]) and math.isnan(got["ask_walk_100"])
    assert got["bid_depth"] == 10.0 and math.isnan(got["bid_depth5c"]) and math.isnan(got["ask_depth5c"])   # no mid


def exact_walk(sizes: list[float], target: int) -> float:
    """Cents from the best level to the one where the running size first reaches target, by decimal arithmetic."""
    total = Decimal(0)
    for i, s in enumerate(sizes):
        total += Decimal(str(s))
        if total >= target:
            return float(i)
    return NAN


def test_whole_hour_numpy_rounding_where_one_message_is_exact() -> None:
    """A table whose first message holds 3.4e10 contracts (the running total of a busy hour) and then a message whose
    sizes add up to exactly 100: the NumPy code, taking one running total over the table, misses the 100 by about 4e-6
    and walks past it. Its cache builder calls it 65,536 rows at a time, which keeps the total small (cache 0 of 9.4M
    values off on 2026-12-15, whole hours 142 of 189M). Alone, the same message reads right in both."""
    sizes = [25.28, 23.03, 51.69]
    px, apx = [0.50, 0.49, 0.48], [0.51, 0.52, 0.53]
    big = ([0.50], [3.4e10], [0.51], [3.4e10])
    table = book_table([big, (px, sizes, apx, sizes)])
    alone = book_table([(px, sizes, apx, sizes)])
    w100 = levels.LEVEL_COLS.index("bid_walk_100")
    assert exact_walk(sizes, 100) == 2.0
    assert table_levels(table)[1][w100] == 2.0 and table_levels(alone)[0][w100] == 2.0
    assert numpy_levels(alone)[0][w100] == 2.0
    # the latent case: when the NumPy code is fixed this reads 2.0 and the assert (not the Numba code) is what to drop
    assert math.isnan(numpy_levels(table)[1][w100])
    assert message_levels(px, sizes, apx, sizes, 0.50, 0.51)[w100] == 2.0


def test_random_sums_of_exactly_100_and_1000_are_found_by_decimals() -> None:
    rng = random.Random(5)
    for _ in range(300):
        k = rng.randint(2, 8)
        target = rng.choice([100, 1000])
        parts = [round(rng.uniform(0.5, target / 2), 2) for _ in range(k - 1)]
        last = round(target - sum(parts), 2)
        if last <= 0:
            continue
        sizes = parts + [last]
        px = [round(0.60 - 0.01 * i, 2) for i in range(len(sizes))]
        got = message_levels(px, sizes, [0.61], [1.0], px[0], 0.61)
        name = "bid_walk_100" if target == 100 else "bid_walk_1000"
        want = exact_walk(sizes, target)
        # a level reaches the target when the decimal sum does; walks over 100 also pass if an earlier prefix reached 100
        assert got[levels.LEVEL_COLS.index(name)] == want, sizes


def test_flat_levels_and_the_errors() -> None:
    t = book_table([([0.5, 0.49], [1.0, 2.0], [0.51], [3.0]), ([], [], [0.52], [1.0])])
    values, offsets = flat_levels(t.column("bid_px"))
    assert values.tolist() == [0.5, 0.49] and offsets.tolist() == [0, 2, 2]
    with pytest.raises(ValueError):
        flat_levels(pa.chunked_array([pa.array([[0.5], None], pa.list_(pa.float64()))]))
    bad = t.set_column(t.schema.get_field_index("bid_sz"), "bid_sz", pa.array([[1.0], [2.0]], pa.list_(pa.float64())))
    with pytest.raises(ValueError):
        table_levels(bad)
