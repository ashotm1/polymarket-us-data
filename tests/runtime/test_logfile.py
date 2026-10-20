"""The shared text log format."""
from datetime import datetime
from pathlib import Path

from runtime.logfile import LogFile


def test_log_file_format_and_problems(tmp_path: Path) -> None:
    log = LogFile(str(tmp_path / "logs"), "record", ("STATUS",), echo=False)
    at = datetime(2026, 10, 20, 9, 5, 7)
    log.write("STATUS", "all fine", at)
    log.write("ERROR", "tennis: broke", at)
    assert (tmp_path / "logs" / "record-2026-10-20.log").read_text(encoding="utf-8") == \
        "2026-10-20 09:05:07 STATUS    all fine\n2026-10-20 09:05:07 ERROR     tennis: broke\n"
    assert (tmp_path / "logs" / "problems.log").read_text(encoding="utf-8") == \
        "2026-10-20 09:05:07 ERROR     tennis: broke\n"
