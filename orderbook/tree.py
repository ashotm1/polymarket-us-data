"""The book hour files of any folder laid out as data/derived/ws/book (<date>/<hour>.parquet), found by the arrival
times they hold, and the silences in them.

orderbook/files.py answers the same for the matches' own folder, through an index that covers every hour. The up/down
markets have a tree of their own, data/updown/{raw,derived} (recorder/ws.py), read here with the folder as an argument
and no index: their books never stop, so any stretch without a message is one the recorder missed. (files.py is not
given a folder argument because the match tables' stamp hashes it: any change there rebuilds them all.)
"""
import glob
import os
from datetime import datetime, timezone

import numpy as np
import pyarrow.parquet as pq

GAP_S = 60.0            # s without a book message in any market = not recorded, as in orderbook/files.py


def spans(folder: str, t0: float, t1: float) -> list[tuple[str, float, float]]:
    """The hour files holding arrivals from t0 to t1, with the first and last arrival (`recv`) each holds, from the
    Parquet statistics (no data read). Only files in date folders from a day before t0 to a day after t1 are looked at
    (a stalled flush puts hours into a later file)."""
    lo_d = datetime.fromtimestamp(t0 - 86400, timezone.utc).strftime("%Y-%m-%d")
    hi_d = datetime.fromtimestamp(t1 + 86400, timezone.utc).strftime("%Y-%m-%d")
    out = []
    for path in sorted(glob.glob(os.path.join(folder, "*", "*.parquet"))):
        if not lo_d <= os.path.basename(os.path.dirname(path)) <= hi_d:
            continue
        md = pq.ParquetFile(path).metadata
        i = md.schema.to_arrow_schema().get_field_index("recv")
        if i < 0:
            continue
        st = [md.row_group(g).column(i).statistics for g in range(md.num_row_groups)]
        st = [x for x in st if x is not None and x.has_min_max]
        if st:
            lo, hi = float(min(x.min for x in st)), float(max(x.max for x in st))
            if hi >= t0 and lo <= t1:
                out.append((path, lo, hi))
    return out


def silences(folder: str, t0: float, t1: float) -> list[tuple[float, float]]:
    """The stretches of [t0, t1] of over GAP_S with no arrival in any market of the folder, its edges included."""
    recv = [np.asarray(pq.read_table(p, columns=["recv"]).column(0).to_numpy(), float) for p, _, _ in spans(folder, t0, t1)]
    s = np.concatenate([*recv, [t0, t1]])
    s = np.unique(s[(s >= t0) & (s <= t1)])
    i = np.flatnonzero(np.diff(s) > GAP_S)
    return [(float(a), float(b)) for a, b in zip(s[i], s[i + 1])]
