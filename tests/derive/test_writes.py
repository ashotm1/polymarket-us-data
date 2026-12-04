"""derive.write_parquet and write_json: a write that fails leaves the old file."""
import json
import os

import pandas as pd
import pytest

from derive import write_json, write_parquet


def test_write_parquet_replaces_and_a_failed_write_keeps_the_old_file(tmp_path) -> None:
    p = str(tmp_path / "t.parquet")
    write_parquet(pd.DataFrame({"a": [1]}), p)
    write_parquet(pd.DataFrame({"a": [2]}), p)
    assert pd.read_parquet(p).a.tolist() == [2] and not os.path.exists(p + ".tmp")
    with pytest.raises(Exception):
        write_parquet(pd.DataFrame({"a": [object()]}), p)       # pyarrow cannot write it
    assert pd.read_parquet(p).a.tolist() == [2]


def test_write_json(tmp_path) -> None:
    p = str(tmp_path / "s.json")
    write_json({"x": 1}, p)
    assert json.load(open(p)) == {"x": 1} and not os.path.exists(p + ".tmp")
