"""The recorders' hourly files and their readers."""
import gzip
import os
from datetime import datetime, timezone
from pathlib import Path

from compression import zstd

from recorder.storage import PLAIN, HourlyGzip, HourlyZstd, gzip_members, next_part, part_of, zstd_pieces

T = datetime(2026, 12, 5, 14, 0, 30, tzinfo=timezone.utc)


def read(path: Path) -> tuple[bytes, str]:
    data, end = b"", ""
    for piece, end in zstd_pieces(str(path)):
        data += piece
    return data, end


def test_hourly_gzip_appends_one_member_per_flush(tmp_path: Path) -> None:
    out = HourlyGzip(str(tmp_path))
    out.flush()                                      # nothing buffered: no file
    assert not os.listdir(tmp_path)
    out.add('{"a":1}\n')
    out.flush()
    out.add('{"b":2}\n')
    out.add('{"c":3}\n')
    out.flush()
    (day,) = os.listdir(tmp_path)
    (hour,) = os.listdir(tmp_path / day)
    assert len(day) == 10 and hour.endswith(".jsonl.gz") and len(hour) == len("00.jsonl.gz")
    path = tmp_path / day / hour
    assert gzip.open(path).read() == b'{"a":1}\n{"b":2}\n{"c":3}\n'
    assert path.read_bytes().count(b"\x1f\x8b\x08") == 2 and out.bytes == 24


def test_hourly_zstd_keeps_one_frame_per_file_readable_after_every_flush(tmp_path: Path) -> None:
    out = HourlyZstd(str(tmp_path))
    out.flush(T)                                     # nothing buffered: no file
    assert not os.listdir(tmp_path)
    out.add('{"a":1}\n')
    out.flush(T)
    path = tmp_path / "2026-12-05" / "14.jsonl.zst"
    assert read(path) == (b'{"a":1}\n', "truncated")          # readable before the frame is finished
    out.add('{"b":2}\n')
    out.add('{"c":3}\n')
    out.flush(T)
    assert read(path) == (b'{"a":1}\n{"b":2}\n{"c":3}\n', "truncated") and out.bytes == 24
    out.close()
    assert read(path) == (b'{"a":1}\n{"b":2}\n{"c":3}\n', "ok")
    assert zstd.decompress(path.read_bytes()) == b'{"a":1}\n{"b":2}\n{"c":3}\n'   # one whole, checked frame


def test_a_new_hour_finishes_the_old_file(tmp_path: Path) -> None:
    out = HourlyZstd(str(tmp_path), PLAIN)
    out.add("x\n")
    out.flush(T)
    out.add("y\n")
    out.flush(T.replace(hour=15))
    assert read(tmp_path / "2026-12-05" / "14.jsonl.zst") == (b"x\n", "ok")
    assert read(tmp_path / "2026-12-05" / "15.jsonl.zst") == (b"y\n", "truncated")


def test_a_restart_starts_the_next_part_and_never_appends(tmp_path: Path) -> None:
    d = tmp_path / "2026-12-05"
    d.mkdir()
    (d / "14.jsonl.gz").write_bytes(gzip.compress(b"old\n"))   # the gzip recorder's part of the hour
    first = HourlyZstd(str(tmp_path))
    first.add("a\n")
    first.flush(T)                                   # crashes here: its frame is never finished
    second = HourlyZstd(str(tmp_path))
    second.add("b\n")
    second.flush(T)
    assert sorted(os.listdir(d), key=part_of) == ["14.jsonl.gz", "14.1.jsonl.zst", "14.2.jsonl.zst"]
    assert read(d / "14.1.jsonl.zst") == (b"a\n", "truncated") and read(d / "14.2.jsonl.zst")[0] == b"b\n"
    assert next_part(str(tmp_path / "missing"), "07").endswith("07.jsonl.zst")


def test_a_zstd_file_cut_off_mid_write_reads_its_whole_blocks(tmp_path: Path) -> None:
    out = HourlyZstd(str(tmp_path), PLAIN)
    out.add("first minute\n")
    out.flush(T)
    path = tmp_path / "2026-12-05" / "14.jsonl.zst"
    whole = path.stat().st_size
    out.add("second minute " * 1000 + "\n")
    out.flush(T)
    path.write_bytes(path.read_bytes()[:whole + 20])          # the second write cut off
    assert read(path) == (b"first minute\n", "truncated")
    path.write_bytes(b"\x28\xb5\x2f\xfd" + b"\xff" * 40)        # a frame header and then garbage
    assert read(path)[1] == "corrupt"


def test_gzip_members_say_how_the_file_ended() -> None:
    a, b = gzip.compress(b"one\n"), gzip.compress(b"two\n")
    assert list(gzip_members(a + b)) == [(b"one\n", "ok"), (b"two\n", "ok")]
    assert [end for _, end in gzip_members(a + b[:len(b) // 2])] == ["ok", "truncated"]
    bad_block = b"\x1f\x8b\x08\x00\x00\x00\x00\x00\x00\xff" + b"\xff" * 8    # a header, then a reserved block type
    assert list(gzip_members(a + bad_block + b)) == [(b"one\n", "ok"), (b"", "corrupt")]   # the rest is skipped
