"""orderbook.tree: which hour files hold a span, and the silences in a folder of its own."""
import os

import pandas as pd

from orderbook import tree

T0 = 1798106400.0          # 2026-12-24 10:00 UTC


def hour(folder, name, recv):
    path = os.path.join(folder, "2026-12-24", name)
    os.makedirs(os.path.dirname(path), exist_ok=True)
    pd.DataFrame({"slug": "cpc-btc-updown-5m-2026-12-24-1000z", "recv": recv}).to_parquet(path)
    return path


def test_silences_span_files_and_include_the_edges(tmp_path) -> None:
    a = hour(tmp_path, "10.parquet", [T0 + i for i in range(100, 200)] + [T0 + i for i in range(300, 3600)])
    b = hour(tmp_path, "11.parquet", [T0 + i for i in range(3650, 4000)])
    assert [p for p, _, _ in tree.spans(str(tmp_path), T0, T0 + 5000)] == [a, b]
    assert [p for p, _, _ in tree.spans(str(tmp_path), T0 + 3700, T0 + 5000)] == [b]
    assert tree.silences(str(tmp_path), T0, T0 + 5000) == [
        (T0, T0 + 100), (T0 + 199, T0 + 300), (T0 + 3999, T0 + 5000)]     # 51 s between the files is no silence


def test_an_empty_folder_is_one_silence(tmp_path) -> None:
    assert tree.silences(str(tmp_path), T0, T0 + 500) == [(T0, T0 + 500)]
