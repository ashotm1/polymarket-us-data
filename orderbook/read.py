"""One market's book messages across the hour files, with the level columns: what market_stats and research load.

A frame per market: its OPEN messages from the hour files of book_files(a, b), in file order, then stably sorted by
time (ties keep the arrival order: the earlier file, then the row in it), with the columns levels.FRAME_COLS and
flo, fhi (the arrival span of the file a message came from, for own_book). The level columns come from the hour's
cache file when it is valid (orderbook.cache), else are computed here from the depth lists (book_hour): the same
values either way.
"""
from collections import defaultdict

import numpy as np
import pandas as pd
import pyarrow as pa

from . import cache, levels
from .files import book_files, book_index, read_rows

STORED = ["slug", "time", "best_bid", "best_ask", "bid_qty", "ask_qty", "open_interest", "shares_traded"]


def book_hour(job):
    """One hour file's OPEN messages of these markets, with the level columns computed from the depth lists and the
    lists dropped: a DataFrame (slug, then levels.FRAME_COLS), or None when it holds none."""
    path, slugs = job
    t = read_rows(path, levels.BOOK_COLS, slugs, open_only=True)
    if not t.num_rows:
        return None
    df = pd.DataFrame(levels.level_rows(t))
    df.insert(0, "slug", t.column("slug").to_numpy())
    return df


def hour_rows(path, slugs, code=None):
    """book_hour's frame, with the level columns read from the hour's cache file when it is valid."""
    if not cache.valid(path, code):
        return book_hour((path, slugs))
    t = read_rows(path, STORED, slugs, open_only=True)
    if not t.num_rows:
        return None
    c = read_rows(cache.cache_path(path), ["slug"] + levels.LEVEL_COLS, slugs)
    if c.num_rows != t.num_rows or not c.column("slug").equals(t.column("slug")):
        raise RuntimeError(f"{path}: its cache file does not line up with it ({c.num_rows:,} rows against "
                           f"{t.num_rows:,})")
    tm = t.column("time").combine_chunks()
    unit = {"s": 1, "ms": 1e3, "us": 1e6, "ns": 1e9}[tm.type.unit]
    col = lambda x, c: np.asarray(x.column(c).to_numpy(), float)
    d = {"slug": t.column("slug").to_numpy(), "t": tm.cast(pa.int64()).to_numpy() / unit,
         "best_bid": col(t, "best_bid"), "best_ask": col(t, "best_ask"), "bid_qty": col(t, "bid_qty"),
         "ask_qty": col(t, "ask_qty"), "oi": col(t, "open_interest"), "traded": col(t, "shares_traded")}
    for k in levels.LEVEL_COLS:
        d[k] = col(c, k)
    return pd.DataFrame(d)


def load_book(slugs, a, b, index=None):
    """{slug: its OPEN book messages from the hour files whose arrival span meets [a - 3600, b] (the state in force
    at a can date from an hour before it), sorted by time with ties in arrival order, with the level columns and
    the file's span (flo, fhi) for own_book}. `index`: book_index(), passed in when loading many times."""
    parts = defaultdict(list)
    index = book_index() if index is None else index
    code = cache.stamp()
    for f in book_files(index, a, b).itertuples():
        x = hour_rows(f.path, slugs, code)
        if x is None:
            continue
        x["flo"], x["fhi"] = f.lo, f.hi
        for k, g in x.groupby("slug", sort=False):
            parts[k].append(g.drop(columns="slug"))
    return {k: pd.concat(v, ignore_index=True).sort_values("t", kind="stable").reset_index(drop=True)
            for k, v in parts.items()}


def own_book(b, a, z):
    """One market's messages from load_book, kept to the files a load for a to z alone would read. A job loads
    the union of its matches' spans, so without this a match's rows would depend on which other matches share
    its job (found 2026-11-17: regrouping the jobs changed 1,912 tennis rows)."""
    return b[(b.fhi >= a - 3600) & (b.flo <= z)].reset_index(drop=True)
