from datetime import UTC, datetime, timedelta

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
