import hashlib
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from deploy import pull
from deploy.pull import hour_end, pick


def test_hour_end() -> None:
    assert hour_end("ws/book/2026-12-20/07.jsonl.zst") == datetime(2026, 12, 20, 8, tzinfo=UTC)
    assert hour_end("ws/book/2026-12-20/23.1.jsonl.zst") == datetime(2026, 12, 21, 0, tzinfo=UTC)
    assert hour_end("scores/2026-12-20/05.jsonl.gz") == datetime(2026, 12, 20, 6, tzinfo=UTC)
    assert hour_end("ws/logs/record-2026-12-20.log") is None
    assert hour_end("ws/subscribed.json") is None


def test_pick_finished_hours_missing_or_other_size_and_changed_logs() -> None:
    now = datetime(2026, 12, 20, 8, 9, tzinfo=UTC)
    remote = {"ws/book/2026-12-20/06.jsonl.zst": 10,        # held at the same size: skipped
              "ws/book/2026-12-20/06.1.jsonl.zst": 5,       # a part after a restart, missing: copied
              "ws/trades/2026-12-20/06.jsonl.zst": 7,       # held at another size: copied again
              "ws/book/2026-12-20/07.jsonl.zst": 10,        # ended 9 minutes ago: not yet
              "ws/logs/record-2026-12-20.log": 300,         # grew: copied
              "scores/logs/record-2026-12-20.log": 50}      # same size: skipped
    local = {"ws/book/2026-12-20/06.jsonl.zst": 10, "ws/trades/2026-12-20/06.jsonl.zst": 3,
             "ws/logs/record-2026-12-20.log": 200, "scores/logs/record-2026-12-20.log": 50}
    hours, logs = pick(remote, local, now, timedelta(minutes=10))
    assert hours == ["ws/book/2026-12-20/06.1.jsonl.zst", "ws/trades/2026-12-20/06.jsonl.zst"]
    assert logs == ["ws/logs/record-2026-12-20.log"]
    hours, _ = pick(remote, local, now + timedelta(minutes=1), timedelta(minutes=10))
    assert "ws/book/2026-12-20/07.jsonl.zst" in hours


def test_both_recordings_are_copied_each_into_its_place(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A made-up server: one hour of the matches and one of the up/down markets, the second damaged on the way."""
    files = {"app/data/raw/ws/book/2026-12-24/10.jsonl.zst": b"matches",
             "app/data/updown/raw/ws/book/2026-12-24/10.jsonl.zst": b"btc"}

    def run(host: str, command: str, stdin: bytes | None = None, capture: bool = False) -> bytes:
        base = command.split()[1].removeprefix("~/")
        mine = {p.removeprefix(base + "/"): b for p, b in files.items() if p.startswith(base + "/ws/")}
        if "sha256sum" in command:
            return "".join(f"{hashlib.sha256(b).hexdigest()}  {p}\n" for p, b in mine.items()).encode()
        return "".join(f"{p}\t{len(b)}\n" for p, b in mine.items()).encode()

    def sftp(host: str, batch: str, cwd: str) -> None:
        for line in batch.splitlines():
            _, source, _, target, _ = line.split('"')
            (Path(cwd) / target).write_bytes(files[source] if files[source] != b"btc" else b"bad")

    monkeypatch.setattr(pull.ssh, "run", run)
    monkeypatch.setattr(pull.ssh, "sftp", sftp)
    monkeypatch.setattr("sys.argv", ["pull", "host", "--to", str(tmp_path / "host" / "raw")])
    with pytest.raises(SystemExit, match="1 files differ"):
        pull.main()
    assert (tmp_path / "host" / "raw" / "ws" / "book" / "2026-12-24" / "10.jsonl.zst").read_bytes() == b"matches"
    assert (tmp_path / "host" / "updown" / "raw" / "ws" / "book" / "2026-12-24").is_dir()
    assert not list((tmp_path / "host" / "updown").rglob("*.jsonl.*"))
