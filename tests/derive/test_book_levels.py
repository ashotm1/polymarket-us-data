"""derive.book_levels, the cache build: each book hour's cache file written once, again when the hour file or the code
changes, removed when its hour is gone (files outside the date folders left alone); check() finds no difference."""
import os

import pyarrow.parquet as pq

from derive import book_levels as bl
from orderbook import cache, files
from tests.orderbook.test_orderbook import A, DAY1, H, make_book, msg, write_hour


def mtimes():
    return {r: os.path.getmtime(cache.cache_path(os.path.join(files.WS_BOOK, r))) for r in files.source_files()}


def test_build_caches_each_hour_once_and_again_when_it_changes(tmp_path, monkeypatch) -> None:
    root = make_book(tmp_path, monkeypatch)
    keep = os.path.join(cache.CACHE, "_index", "files.parquet")        # not a date folder: never an orphan
    os.makedirs(os.path.dirname(keep))
    pq.write_table(pq.read_table(os.path.join(root, "2026-12-01", "10.parquet")), keep)
    bl.build(workers=1)
    paths = [os.path.join(root, r) for r in files.source_files()]
    assert all(cache.valid(p) for p in paths)
    first = mtimes()
    bl.build(workers=1)
    assert mtimes() == first                                         # nothing new: nothing written
    write_hour(root, "2026-12-01/23.parquet", [msg(A, DAY1 + 23.5 * H, DAY1 + 23.5 * H, bid=0.47)])
    bl.build(workers=1)
    again = mtimes()
    assert again["2026-12-01/23.parquet"] != first["2026-12-01/23.parquet"]
    assert {k: v for k, v in again.items() if k != "2026-12-01/23.parquet"} == \
        {k: v for k, v in first.items() if k != "2026-12-01/23.parquet"}
    gone = os.path.join(root, "2026-12-03", "12.parquet")
    os.remove(gone)
    bl.build(workers=1)
    assert not os.path.exists(cache.cache_path(gone)) and os.path.exists(keep)
    assert bl.check(n=5) == []
