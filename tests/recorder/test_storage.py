"""The recorders' hourly gzip files."""
import gzip
import os
from pathlib import Path

from recorder.storage import HourlyGzip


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
