"""orderbook on small made-up book hour files: which markets' books are complete, one market's frames across files
(ties kept in arrival order), the per-hour cache (the same frames; ignored when its hour file or the code changed; an
error when it does not line up), and read_rows' row groups."""
import os

import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import pytest

from orderbook import cache, files, levels, read

DAY1 = pd.Timestamp("2026-12-01", tz="UTC").timestamp()
H = 3600.0
SCHEMA = pa.schema([("recv", pa.float64()), ("time", pa.timestamp("us")), ("slug", pa.string()),
                    ("state", pa.string()), ("best_bid", pa.float64()), ("best_ask", pa.float64()),
                    ("bid_qty", pa.float64()), ("ask_qty", pa.float64()), ("bid_px", pa.list_(pa.float64())),
                    ("bid_sz", pa.list_(pa.float64())), ("ask_px", pa.list_(pa.float64())),
                    ("ask_sz", pa.list_(pa.float64())), ("open_interest", pa.float64()),
                    ("shares_traded", pa.float64())])
A, S, B = "aec-atp-aaa-bbb-2026-12-01", "asc-atp-aaa-bbb-2026-12-01-gs-pos-1pt5", "aec-wta-ccc-ddd-2026-12-01"


def msg(slug, recv, t, state="OPEN", bid=0.50, ask=0.52, size=20.0):
    """One book message: two levels a side (the second 1c further out, 100 contracts)."""
    return {"recv": recv, "time": pd.Timestamp(t, unit="s"), "slug": slug, "state": state, "best_bid": bid,
            "best_ask": ask, "bid_qty": size, "ask_qty": size, "bid_px": [bid, round(bid - 0.01, 2)],
            "bid_sz": [size, 100.0], "ask_px": [ask, round(ask + 0.01, 2)], "ask_sz": [size, 100.0],
            "open_interest": 5.0, "shares_traded": recv - DAY1}


def write_hour(root, rel, rows):
    path = os.path.join(root, *rel.split("/"))
    os.makedirs(os.path.dirname(path), exist_ok=True)
    pq.write_table(pa.Table.from_pylist(rows, schema=SCHEMA), path)
    return path


def make_book(tmp_path, monkeypatch):
    """Four hour files; the book folder, the index and the cache pointed at tmp_path."""
    root = str(tmp_path / "ws_book")
    monkeypatch.setattr(files, "WS_BOOK", root)
    monkeypatch.setattr(files, "INDEX", str(tmp_path / "index"))
    monkeypatch.setattr(cache, "CACHE", str(tmp_path / "book_levels"))
    write_hour(root, "2026-12-01/10.parquet", [
        msg(B, DAY1 + 10.0 * H, DAY1 + 10.0 * H),                       # B: no close message
        msg(A, DAY1 + 10.1 * H, DAY1 + 10.1 * H, bid=0.40),
        msg(A, DAY1 + 10.2 * H, DAY1 + 10.1 * H, bid=0.41),             # same time as the row before: a tie
        msg(S, DAY1 + 10.3 * H, DAY1 + 10.3 * H),
        msg(B, DAY1 + 10.4 * H, DAY1 + 10.4 * H, bid=0.30),
    ])
    write_hour(root, "2026-12-01/11.parquet", [
        msg(A, DAY1 + 11.0 * H, DAY1 + 10.1 * H, bid=0.42),             # the tie again, from the next file
        msg(A, DAY1 + 11.1 * H, DAY1 + 11.1 * H, state="HALTED"),       # a pause, not a close
        msg(A, DAY1 + 11.2 * H, DAY1 + 11.2 * H, bid=0.45),
        msg(A, DAY1 + 11.3 * H, DAY1 + 11.3 * H, state="CLOSED"),
        msg(S, DAY1 + 11.4 * H, DAY1 + 11.4 * H, state="EXPIRED"),
        msg("aec-x-late-2026-12-01", DAY1 + 11.5 * H, DAY1 + 11.5 * H),
    ])
    write_hour(root, "2026-12-01/23.parquet", [
        msg("aec-x-late-2026-12-01", DAY1 + 23.5 * H, DAY1 + 23.5 * H),   # x-late is still open at 23:30
    ])
    # two days later: B is stale (no message for over 2 days); c closed under an hour before the newest arrival
    write_hour(root, "2026-12-03/12.parquet", [
        msg("aec-c-2026-12-03", DAY1 + 2 * 86400 + 12.0 * H, DAY1 + 2 * 86400 + 12.0 * H),
        msg("aec-c-2026-12-03", DAY1 + 2 * 86400 + 12.5 * H, DAY1 + 2 * 86400 + 12.5 * H, state="EXPIRED"),
        msg("aec-d-2026-12-03", DAY1 + 2 * 86400 + 12.9 * H, DAY1 + 2 * 86400 + 12.9 * H),
    ])
    return root


@pytest.fixture
def book(tmp_path, monkeypatch):
    return make_book(tmp_path, monkeypatch)


def reference(slug):
    """One market's frame the plain way: each file's OPEN rows of it, level columns from the whole file's rows."""
    parts = []
    for f in files.book_index().itertuples():
        t = pq.read_table(f.path, columns=levels.BOOK_COLS)
        t = t.filter(pc.and_(pc.equal(t.column("slug"), slug), pc.equal(t.column("state"), "OPEN")))
        if t.num_rows:
            df = pd.DataFrame(levels.level_rows(t))
            df["flo"], df["fhi"] = f.lo, f.hi
            parts.append(df)
    return pd.concat(parts, ignore_index=True).sort_values("t", kind="stable").reset_index(drop=True)


def load_all():
    return read.load_book([A, S, B], DAY1, DAY1 + 3 * 86400)


def test_complete_markets(book) -> None:
    assert files.complete_markets(workers=1) == {A, S, B}    # c closed too recently; d and x-late still open
    f, fm, _ = files.read_index()
    m = files.market_table(f, fm)
    assert m.close_state[A] == "CLOSED" and m.close_state[S] == "EXPIRED" and m.close_state[B] == "stale"
    assert m.close[A] == DAY1 + 11.3 * H                     # the HALTED message before it is not a close


def test_load_book_keeps_arrival_order_across_files(book) -> None:
    got = load_all()
    for slug in (A, S, B):
        pd.testing.assert_frame_equal(got[slug], reference(slug))
    assert list(got[A].columns) == levels.FRAME_COLS + ["flo", "fhi"]
    assert got[A].best_bid.tolist() == [0.40, 0.41, 0.42, 0.45]   # the tie at 10:06 kept in arrival order
    a = got[A]
    assert len(read.own_book(a, DAY1 + 12.5 * H, DAY1 + 13 * H)) == 2    # only the 11:00 file reaches 11:30 and later


def test_cache_gives_the_computed_frames_and_is_ignored_when_stale(book, monkeypatch) -> None:
    want = load_all()                                        # no cache yet: computed from the depth lists
    paths = [os.path.join(book, r) for r in files.source_files()]
    assert not any(cache.valid(p) for p in paths)
    for p in paths:
        cache.write(p)
    assert all(cache.valid(p) for p in paths)
    computed = []
    real = read.book_hour
    monkeypatch.setattr(read, "book_hour", lambda job: computed.append(job) or real(job))
    got = load_all()
    assert computed == []                                    # every hour read through its cache
    for slug in want:
        pd.testing.assert_frame_equal(got[slug], want[slug])
    # an hour file written again (one more message): its cache no longer matches it and is not used
    p = write_hour(book, "2026-12-01/11.parquet", [
        msg(A, DAY1 + 11.0 * H, DAY1 + 10.1 * H, bid=0.42), msg(A, DAY1 + 11.2 * H, DAY1 + 11.2 * H, bid=0.45),
        msg(A, DAY1 + 11.25 * H, DAY1 + 11.25 * H, bid=0.46), msg(A, DAY1 + 11.3 * H, DAY1 + 11.3 * H, state="CLOSED")])
    assert not cache.valid(p)
    got = load_all()
    assert [j[0] for j in computed] == [p]
    pd.testing.assert_frame_equal(got[A], reference(A))
    assert got[A].best_bid.tolist() == [0.40, 0.41, 0.42, 0.45, 0.46]
    # new level code (or format): every cache file is stale
    monkeypatch.setattr(cache, "FORMAT", cache.FORMAT + 1)
    assert not any(cache.valid(q) for q in paths)


def test_a_cache_file_that_does_not_line_up_is_an_error(book) -> None:
    p = os.path.join(book, "2026-12-01", "10.parquet")
    cache.write(p)
    c = pq.read_table(cache.cache_path(p))
    pq.write_table(c.slice(0, c.num_rows - 1), cache.cache_path(p))   # a row lost, the metadata kept
    assert cache.valid(p)
    with pytest.raises(RuntimeError, match="does not line up"):
        read.hour_rows(p, [A, S, B])


def test_read_rows_decodes_only_the_row_groups_of_its_markets(tmp_path, monkeypatch) -> None:
    p = str(tmp_path / "x.parquet")
    pq.write_table(pa.table({"slug": ["a"] * 3 + ["b"] * 3 + ["c"] * 3, "v": list(range(9)),
                             "state": ["OPEN"] * 8 + ["HALTED"]}), p, row_group_size=3)
    seen = []
    real = pq.ParquetFile.read_row_groups
    monkeypatch.setattr(pq.ParquetFile, "read_row_groups", lambda self, g, **k: seen.append(list(g)) or real(self, g, **k))
    assert files.read_rows(p, ["v"], ["c", "a"]).column("v").to_pylist() == [0, 1, 2, 6, 7, 8]
    assert seen == [[0, 2]]
    assert files.read_rows(p, ["v"], ["c", "a"], open_only=True).column("v").to_pylist() == [0, 1, 2, 6, 7]
    assert files.read_rows(p, ["v"], []).num_rows == 0
