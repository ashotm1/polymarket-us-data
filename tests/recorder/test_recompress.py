"""Recompressing the gzip hours: same bytes or nothing changes."""
import gzip
import hashlib
import os
from pathlib import Path

from compression import zstd

from recorder import recompress as r

PAST = 1_790_000_000      # a fixed modification time, 2026-09-21


def gz(path: Path, members: list[bytes], tail: bytes = b"") -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(b"".join(gzip.compress(m) for m in members) + tail)
    os.utime(path, (PAST, PAST))
    return path


def test_a_whole_file_becomes_zstd_with_the_same_bytes_and_time(tmp_path: Path) -> None:
    f = gz(tmp_path / "book" / "2026-12-05" / "14.jsonl.gz", [b'{"a":1}\n', b'{"b":2}\n{"c":3}\n'])
    row = r.convert(str(f))
    z = tmp_path / "book" / "2026-12-05" / "14.jsonl.zst"
    content = b'{"a":1}\n{"b":2}\n{"c":3}\n'
    assert row["status"] == "converted" and not f.exists() and not Path(str(z) + ".tmp").exists()
    assert zstd.decompress(z.read_bytes()) == content and os.path.getmtime(z) == PAST
    assert row["sha256"] == hashlib.sha256(content).hexdigest() and row["content_bytes"] == len(content)


def test_a_cut_off_or_broken_file_is_kept_as_gzip(tmp_path: Path) -> None:
    whole = gzip.compress(b"two\n")
    cut = gz(tmp_path / "a" / "14.jsonl.gz", [b"one\n"], whole[:len(whole) // 2])
    bad = gz(tmp_path / "b" / "14.jsonl.gz", [b"one\n"], b"\x1f\x8b\x08\x00\x00\x00\x00\x00\x00\xff" + b"\xff" * 8)
    assert r.convert(str(cut))["status"] == "kept: gzip truncated"
    assert r.convert(str(bad))["status"] == "kept: gzip corrupt"
    assert sorted(os.listdir(tmp_path / "a")) == sorted(os.listdir(tmp_path / "b")) == ["14.jsonl.gz"]


def test_a_run_stopped_before_deleting_the_gzip_is_finished(tmp_path: Path) -> None:
    f = gz(tmp_path / "14.jsonl.gz", [b"x\n"])
    (tmp_path / "14.jsonl.zst").write_bytes(zstd.compress(b"x\n"))
    assert r.convert(str(f))["status"] == "converted earlier; gzip deleted now" and not f.exists()


def test_a_different_file_under_the_zstd_name_is_never_replaced(tmp_path: Path) -> None:
    f = gz(tmp_path / "14.jsonl.gz", [b"x\n"])
    (tmp_path / "14.jsonl.zst").write_bytes(zstd.compress(b"other\n"))
    assert r.convert(str(f))["status"] == "kept: a different file already has the zstd name"
    assert f.exists() and zstd.decompress((tmp_path / "14.jsonl.zst").read_bytes()) == b"other\n"


def test_both_layouts_are_found(tmp_path: Path) -> None:
    for n in ["2026-10-17/12.jsonl.gz", "book/2026-12-05/14.jsonl.gz", "trades/2026-12-05/14.jsonl.gz",
              "book/2026-12-05/15.jsonl.zst"]:
        (tmp_path / n).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / n).write_bytes(b"")
    assert [os.path.relpath(p, tmp_path).replace(os.sep, "/") for p in r.gz_files(str(tmp_path))] == \
        ["2026-10-17/12.jsonl.gz", "book/2026-12-05/14.jsonl.gz", "trades/2026-12-05/14.jsonl.gz"]
