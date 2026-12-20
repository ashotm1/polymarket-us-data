import gzip
import json

import pandas as pd

from recorder.compare import pair, score_lines


def test_pair_counts_scope_and_lag() -> None:
    a = pd.DataFrame({"slug": ["m1", "m1", "m1", "m2"], "time": [1, 1, 2, 5], "recv": [10.0, 10.1, 11.0, 12.0]})
    b = pd.DataFrame({"slug": ["m1", "m1", "m3"], "time": [1, 2, 7], "recv": [10.05, 11.05, 13.0]})
    r = pair(a, b, ["slug", "time"], "slug")
    # m1: A holds time 1 twice, B once (paired with A's first); time 2 in both. m2 only in A, m3 only in B.
    assert (r["n_a"], r["n_b"], r["only_a"], r["only_b"]) == (4, 3, 1, 0)
    assert (r["mkts_both"], r["mkts_only_a"], r["mkts_only_b"]) == (1, 1, 1)
    assert abs(r["lag_ms"] - 50) < 1e-6


def test_pair_by_id_with_nothing_shared() -> None:
    a = pd.DataFrame({"slug": ["m1"], "id": ["t1"], "recv": [1.0]})
    b = pd.DataFrame({"slug": ["m1"], "id": ["t2"], "recv": [1.0]})
    r = pair(a, b, ["id"], "slug")
    assert (r["only_a"], r["only_b"]) == (1, 1) and r["lag_ms"] != r["lag_ms"]     # NaN: nothing matched


def test_score_lines_reads_state_lines_across_members(tmp_path) -> None:
    lines = [{"recv": 1.0, "kind": "new", "event": {}},
             {"recv": 2.0, "kind": "state", "slug": "s", "score": "1-0", "period": "S1",
              "eventState": {"updatedAt": "u1"}}]
    path = tmp_path / "05.jsonl.gz"
    with open(path, "wb") as f:                       # two members, as the recorder appends once a minute
        for r in lines:
            f.write(gzip.compress((json.dumps(r) + "\n").encode()))
    df = score_lines(str(path))
    assert df.to_dict("records") == [{"slug": "s", "updated": "u1", "score": "1-0", "period": "S1", "recv": 2.0}]
    assert score_lines(str(tmp_path / "missing.gz")).empty
