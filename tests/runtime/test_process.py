""".env, the restart loop and the single-instance lock."""
import os
from pathlib import Path

import pytest

from runtime import process


def test_load_env_keeps_existing_variables(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    env = tmp_path / ".env"
    env.write_text("# comment\nKT_A = one\nKT_B=two\nKT_EMPTY=\n=nokey\nKT_C=three\n", encoding="utf-8")
    monkeypatch.setenv("KT_C", "mine")
    for k in ("KT_A", "KT_B", "KT_EMPTY"):
        monkeypatch.delenv(k, raising=False)
    process.load_env(str(env))
    assert os.environ["KT_A"] == "one" and os.environ["KT_B"] == "two" and os.environ["KT_C"] == "mine"
    assert "KT_EMPTY" not in os.environ


def test_keep_running_restarts_after_a_crash(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(process.time, "sleep", lambda s: None)
    calls, crashes, stops = [], [], []

    def once() -> None:
        calls.append(1)
        if len(calls) < 3:
            raise RuntimeError(f"crash {len(calls)}")

    process.keep_running(once, crashes.append, lambda: stops.append(1))
    assert len(calls) == 3 and len(stops) == 3
    assert len(crashes) == 2 and "RuntimeError: crash 2" in crashes[1]


def test_single_instance(tmp_path: Path) -> None:
    lock = process.single_instance(str(tmp_path / "x.lock"))
    assert lock is not None
    assert process.single_instance(str(tmp_path / "x.lock")) is None
    lock.close()
