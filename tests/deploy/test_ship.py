import io
import os
import subprocess
import tarfile
from pathlib import Path

import pytest

from deploy import ship
from deploy.ship import code_hash, pack


def test_crlf_checkout_is_not_uncommitted_and_ships_lf(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    def run(*args: str) -> None:
        subprocess.run(["git", "-c", "user.name=t", "-c", "user.email=t@t", *args], cwd=tmp_path,
                       check=True, capture_output=True)
    run("init", "-q")
    run("config", "core.autocrlf", "true")
    script = tmp_path / "a.sh"
    script.write_bytes(b"x\ny\n")
    run("add", "a.sh")
    run("commit", "-q", "-m", "a")
    script.unlink()
    run("checkout", "--", "a.sh")                   # as on Windows: CRLF on disk, LF in the commit
    assert script.read_bytes() == b"x\r\ny\r\n"
    monkeypatch.setattr(ship, "ROOT", str(tmp_path))

    def rewrite(content: bytes) -> None:            # as an editor saves it: same file, a later mtime
        script.write_bytes(content)
        later = script.stat().st_mtime + 10
        os.utime(script, (later, later))

    rewrite(b"x\r\ny\r\n")
    assert ship.uncommitted(["a.sh"], False) == []
    assert ship.committed_files(["a.sh"], False)["a.sh"][0] == b"x\ny\n"

    rewrite(b"x\r\nz\r\n")                          # a real edit is still caught
    assert ship.uncommitted(["a.sh"], False) == [" M a.sh"]


def test_pack_layout_and_modes() -> None:
    code = {"deploy/activate.sh": (b"echo hi\n", 0o755), "requirements.txt": (b"x==1\n", 0o644)}
    blob = pack(code, {"derived/league_stats.csv": b"league,sport\n"}, "role=r\ncode=abc\n")
    with tarfile.open(fileobj=io.BytesIO(blob)) as t:
        members = {m.name: m for m in t.getmembers()}
        assert set(members) == {"release/deploy/activate.sh", "release/requirements.txt", "release/STAMP",
                                "data/derived/league_stats.csv"}
        assert members["release/deploy/activate.sh"].mode == 0o755
        stamp = t.extractfile(members["release/STAMP"])
        assert stamp is not None and stamp.read() == b"role=r\ncode=abc\n"


def test_code_hash_sees_content_and_path_not_order_or_mode() -> None:
    a = {"x.py": (b"1", 0o644), "y.py": (b"2", 0o644)}
    assert code_hash(a) == code_hash(dict(reversed(list(a.items()))))
    assert code_hash(a) == code_hash({"x.py": (b"1", 0o755), "y.py": (b"2", 0o644)})
    assert code_hash(a) != code_hash({"x.py": (b"1", 0o644), "y.py": (b"3", 0o644)})
    assert code_hash(a) != code_hash({"x.py": (b"1", 0o644), "z.py": (b"2", 0o644)})
