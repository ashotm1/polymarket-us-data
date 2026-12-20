import io
import tarfile

from deploy.ship import code_hash, pack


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
