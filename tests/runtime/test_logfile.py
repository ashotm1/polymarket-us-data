"""The shared text log format, and the CSV files of measurements."""
from datetime import datetime, timezone
from pathlib import Path

from runtime.logfile import LogFile, append_csv


def test_log_file_format_and_problems(tmp_path: Path) -> None:
    log = LogFile(str(tmp_path / "logs"), "record", ("STATUS",), echo=False)
    at = datetime(2026, 10, 20, 9, 5, 7)
    log.write("STATUS", "all fine", at)
    log.write("ERROR", "tennis: broke", at)
    assert (tmp_path / "logs" / "record-2026-10-20.log").read_text(encoding="utf-8") == \
        "2026-10-20 09:05:07 STATUS    all fine\n2026-10-20 09:05:07 ERROR     tennis: broke\n"
    assert (tmp_path / "logs" / "problems.log").read_text(encoding="utf-8") == \
        "2026-10-20 09:05:07 ERROR     tennis: broke\n"


def test_append_csv_one_file_per_date_header_once(tmp_path: Path) -> None:
    t = datetime(2026, 12, 20, 23, 59, tzinfo=timezone.utc)
    append_csv(str(tmp_path), {"time": "a", "x": 1}, t)
    append_csv(str(tmp_path), {"time": "b", "x": None}, t)
    append_csv(str(tmp_path), {"time": "c", "x": 3}, datetime(2026, 12, 21, tzinfo=timezone.utc))
    assert (tmp_path / "2026-12-20.csv").read_text() == "time,x\na,1\nb,\n"
    assert (tmp_path / "2026-12-21.csv").read_text() == "time,x\nc,3\n"
