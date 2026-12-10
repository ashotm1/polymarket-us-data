"""The Parquet builder: the C++ path gives the same rows as the per-line row functions, and every table comes out
sorted by market (each market's rows in arrival order), also when sorted run by run or in place (--resort)."""
import gzip
import json
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from compression import zstd

from recorder import ws_to_parquet as w
from recorder.storage import LONG

USD = "USD"
BOOK = {"recv": 1.5, "msg": {"requestId": "book-1", "subscriptionType": "SUBSCRIPTION_TYPE_MARKET_DATA", "marketData": {
    "marketSlug": "aec-a", "state": "MARKET_STATE_OPEN", "transactTime": "2026-10-19T08:59:39.252357974Z",
    "bids": [{"px": {"value": "0.5600", "currency": USD}, "qty": "1.0000"},
             {"px": {"value": "0.5000", "currency": USD}, "qty": "1.1"}],
    "offers": [{"px": {"value": "0.5800", "currency": USD}, "qty": "20.0000"}],
    "stats": {"openPx": {"value": "0.41", "currency": USD}, "lastTradePx": {"value": "0.6400", "currency": USD},
              "lastTradeQty": "1.0000", "sharesTraded": "3.1", "notionalTraded": {"value": "1.5057"},
              "openInterest": "2.08", "currentPx": {"value": "0.58"}, "lastPriceSample": None}}}}
EMPTY = {"recv": 2.25, "msg": {"marketData": {"marketSlug": "aec-b", "state": "MARKET_STATE_EXPIRED",
                                              "transactTime": "2026-10-19T09:00:00Z", "bids": [],
                                              "stats": {"sharesTraded": "0"}}}}
TRADE = {"recv": 3.0, "msg": {"trade": {
    "marketSlug": "aec-a", "price": {"value": "0.9900", "currency": USD}, "quantity": {"value": "1.0000"},
    "tradeTime": "2026-10-19T08:59:39.296727129Z", "id": "T1", "state": "TRADE_STATE_NEW",
    "maker": {"side": "ORDER_SIDE_SELL", "intent": "ORDER_INTENT_BUY_SHORT", "action": "ORDER_ACTION_BUY"},
    "taker": {"side": "ORDER_SIDE_BUY", "intent": "ORDER_INTENT_BUY_LONG"}}}}
OTHER = {"recv": 4.0, "msg": {"requestId": "book-2", "error": "max subscriptions per connection reached"}}


def line(m: dict[str, Any]) -> bytes:
    return (json.dumps(m) + "\n").encode()


def by_market(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Rows stably sorted by slug, those without one last: a written table's order."""
    return sorted(rows, key=lambda r: (r["slug"] is None, r["slug"] or ""))


def expected(msgs: list[dict[str, Any]]) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """The old per-line result: book_row / trade_row through Arrow, so the types match, sorted by market."""
    book = [w.book_row(m["recv"], m["msg"]["marketData"]) for m in msgs if "marketData" in m["msg"]]
    trades = [w.trade_row(m["recv"], m["msg"]["trade"]) for m in msgs if "trade" in m["msg"]]
    return (by_market(pa.Table.from_pylist(book, schema=w.BOOK).to_pylist()),
            by_market(pa.Table.from_pylist(trades, schema=w.TRADES).to_pylist()))


def run(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, members: list[bytes]) -> tuple[str, list[Any], list[Any]]:
    raw = tmp_path / "00.jsonl.gz"
    raw.write_bytes(b"".join(gzip.compress(m) for m in members))
    monkeypatch.setattr(w, "OUT", str(tmp_path / "out"))
    report = w.build(("2026-10-19", "00", [str(raw)]))
    read = lambda table: pq.read_table(tmp_path / "out" / table / "2026-10-19" / "00.parquet").to_pylist()
    return report, read("book"), read("trades")


def test_cpp_path_gives_the_row_functions_rows(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    msgs = [BOOK, TRADE, EMPTY, OTHER, BOOK]
    report, book, trades = run(tmp_path, monkeypatch, [line(BOOK) + line(TRADE), line(EMPTY) + line(OTHER) + line(BOOK)])
    assert (book, trades) == expected(msgs)
    assert "0 bad lines" in report and "line by line" not in report
    assert [r["slug"] for r in book] == ["aec-a", "aec-a", "aec-b"]      # aec-b arrived between the two aec-a rows
    assert book[2]["bid_px"] == [] and book[2]["ask_px"] == [] and book[2]["best_bid"] is None
    assert book[0]["time"].microsecond == 252357                 # nanoseconds cut off, not rounded


def test_a_malformed_line_sends_its_minute_line_by_line(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    report, book, trades = run(tmp_path, monkeypatch, [line(BOOK), line(TRADE) + b'{"recv": 9, "msg": {\n' + line(EMPTY),
                                                       line(BOOK)])
    assert (book, trades) == expected([BOOK, TRADE, EMPTY, BOOK])     # same rows by either path
    assert "1 bad lines" in report and "1 pieces line by line" in report


def test_an_hour_with_no_trades_still_counts_as_built(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    report, book, trades = run(tmp_path, monkeypatch, [line(BOOK)])
    assert len(book) == 1 and trades == []                        # the trades file exists, empty
    assert pq.read_schema(tmp_path / "out" / "trades" / "2026-10-19" / "00.parquet").equals(w.TRADES)


def test_watch_builds_five_minutes_after_each_utc_hour() -> None:
    hour = 1792648800.0                                          # 2026-10-22 06:00 UTC
    assert w.next_run(hour + 3 * 60) == hour + 5 * 60            # 06:03 -> 06:05
    assert w.next_run(hour + 5 * 60) == hour + 3600 + 5 * 60     # just built at 06:05 -> 07:05
    assert w.next_run(hour + 59 * 60) == hour + 3600 + 5 * 60    # 06:59 -> 07:05


def test_a_file_cut_off_mid_write_keeps_its_whole_lines(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    whole = gzip.compress(line(BOOK) + line(TRADE))
    cut = gzip.compress(line(EMPTY) + line(BOOK))
    raw = tmp_path / "00.jsonl.gz"
    raw.write_bytes(whole + cut[:len(cut) // 2])
    monkeypatch.setattr(w, "OUT", str(tmp_path / "out"))
    report = w.build(("2026-10-19", "00", [str(raw)]))
    book = pq.read_table(tmp_path / "out" / "book" / "2026-10-19" / "00.parquet").to_pylist()
    assert book[0] == expected([BOOK])[0][0] and report.startswith("2026-10-19 00:")


def zst_file(path: Path, minutes: list[bytes], finish: bool = True) -> None:
    """A recorder-style zstd file: one frame, each minute flushed as whole blocks."""
    c = zstd.ZstdCompressor(options=LONG)
    path.write_bytes(b"".join(c.compress(m) + c.flush(zstd.ZstdCompressor.FLUSH_BLOCK) for m in minutes)
                     + (c.flush() if finish else b""))


def built(tmp_path: Path, files: list[Path], out: str) -> tuple[str, list[Any], list[Any]]:
    report = w.build(("2026-10-19", "00", [str(f) for f in files]), out=str(tmp_path / out))
    read = lambda table: pq.read_table(tmp_path / out / table / "2026-10-19" / "00.parquet").to_pylist()
    return report, read("book"), read("trades")


def test_a_zstd_file_gives_the_same_rows_as_its_gzip_twin(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(w, "ZST_PIECE", 300)                     # several pieces, cut between lines
    minutes = [line(BOOK) + line(TRADE), line(EMPTY) + line(OTHER) + line(BOOK), line(TRADE) * 3]
    gz, zst = tmp_path / "00.jsonl.gz", tmp_path / "00.jsonl.zst"
    gz.write_bytes(b"".join(gzip.compress(m) for m in minutes))
    zst_file(zst, minutes)
    _, book_gz, trades_gz = built(tmp_path, [gz], "from_gz")
    report, book_zst, trades_zst = built(tmp_path, [zst], "from_zst")
    assert (book_zst, trades_zst) == (book_gz, trades_gz) == expected([BOOK, TRADE, EMPTY, OTHER, BOOK] + [TRADE] * 3)
    assert "0 bad lines" in report


def test_a_zstd_file_cut_off_mid_write_keeps_its_whole_lines(tmp_path: Path) -> None:
    zst = tmp_path / "00.jsonl.zst"
    zst_file(zst, [line(BOOK) + line(TRADE)], finish=False)
    whole = zst.stat().st_size
    zst_file(zst, [line(BOOK) + line(TRADE), line(EMPTY) * 200], finish=False)
    zst.write_bytes(zst.read_bytes()[:whole + 30])               # the recorder died writing the second minute
    _, book, trades = built(tmp_path, [zst], "out")
    assert (book, trades) == expected([BOOK, TRADE])


def test_an_hour_is_its_files_in_folder_then_part_order(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(w, "RAW", str(tmp_path))
    names = ["2026-10-19/00.jsonl.gz", "book/2026-10-19/00.jsonl.gz", "book/2026-10-19/00.1.jsonl.zst",
             "book/2026-10-19/00.2.jsonl.zst", "trades/2026-10-19/00.jsonl.zst"]
    for n in names[::-1] + ["book/2026-10-19/00.jsonl.zst.tmp", "book/2026-10-19/01.jsonl.zst"]:
        (tmp_path / n).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / n).write_bytes(b"")
    groups = w.raw_hours()
    assert groups[("2026-10-19", "00")] == [str(tmp_path / n) for n in names]   # the temp file is not a part
    assert set(groups) == {("2026-10-19", "00"), ("2026-10-19", "01")}


def test_a_restarted_hour_reads_its_gzip_part_then_its_zstd_part(tmp_path: Path) -> None:
    gz, zst = tmp_path / "00.jsonl.gz", tmp_path / "00.1.jsonl.zst"
    gz.write_bytes(gzip.compress(line(BOOK)))
    zst_file(zst, [line(TRADE) + line(EMPTY)])
    _, book, trades = built(tmp_path, [gz, zst], "out")
    assert (book, trades) == expected([BOOK, TRADE, EMPTY])


def write_rows(path: Path, slugs: list[str | None]) -> None:
    """A book-like table in arrival order: row i has recv = i."""
    pq.write_table(pa.table({"recv": [float(i) for i in range(len(slugs))], "slug": pa.array(slugs, pa.string())}),
                   path, row_group_size=2)


def test_a_table_sorted_run_by_run_keeps_each_market_whole_in_arrival_order(tmp_path: Path,
                                                                            monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(w, "SORT_ROWS", 3)                       # several runs: c (4 rows) alone, then a + b
    slugs = ["c", "b", None, "a", "c", "b", "c", "a", None, "c"]
    src = tmp_path / "x.parquet"
    write_rows(src, slugs)
    assert w.slug_runs(pa.array(slugs, pa.string()), 3) == [["a"], ["b"], ["c"]]
    assert w.slug_runs(pa.array(slugs, pa.string()), 4) == [["a", "b"], ["c"]]
    n = w.sort_by_market(str(src), str(src))                      # in place
    t = pq.read_table(src)
    assert n == len(slugs) and t.column("slug").to_pylist() == ["a", "a", "b", "b", "c", "c", "c", "c", None, None]
    assert t.column("recv").to_pylist() == [3.0, 7.0, 1.0, 5.0, 0.0, 4.0, 6.0, 9.0, 2.0, 8.0]   # arrival order kept
    assert pq.read_schema(src).metadata[b"order"] == w.ORDER[b"order"]
    assert not list(tmp_path.glob("*.sorting"))


def test_resort_sorts_only_the_tables_not_sorted_yet(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(w, "OUT", str(tmp_path))
    old, new = tmp_path / "book" / "2026-12-01" / "00.parquet", tmp_path / "trades" / "2026-12-01" / "00.parquet"
    old.parent.mkdir(parents=True)
    new.parent.mkdir(parents=True)
    write_rows(old, ["b", "a", "b"])
    write_rows(tmp_path / "raw_order.parquet", ["b", "a"])
    w.sort_by_market(str(tmp_path / "raw_order.parquet"), str(new))
    before = new.stat().st_mtime_ns
    w.resort(workers=1)
    assert pq.read_table(old).column("recv").to_pylist() == [1.0, 0.0, 2.0]
    assert new.stat().st_mtime_ns == before                      # already sorted: left alone


def test_an_empty_hour_is_sorted_to_an_empty_table(tmp_path: Path) -> None:
    src, dst = tmp_path / "e.parquet", tmp_path / "f.parquet"
    pq.write_table(pa.table({"recv": pa.array([], pa.float64()), "slug": pa.array([], pa.string())}), src)
    assert w.sort_by_market(str(src), str(dst)) == 0 and pq.read_table(dst).num_rows == 0
