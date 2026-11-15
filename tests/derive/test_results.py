"""Settlements from the daily market report, and the built table where data/ exists."""
import os
from pathlib import Path

import pandas as pd
import pytest

from derive import data
from derive.results import report_file


def test_report_file_keeps_rows_on_or_after_maturity(tmp_path: Path) -> None:
    p = tmp_path / "report.csv.gz"
    pd.DataFrame({"Business Date": ["2026-11-01", "2026-11-01", "2026-11-01"],
                  "Symbol": ["aec-a", "aec-b", "aec-c"],
                  "Maturity Date": ["2026-11-01", "2026-10-30", "2026-11-05"],
                  "Settlement Price": [1.0, 0.5, 0.99],
                  "Open Interest": [1, 2, 3]}).to_csv(p, index=False)
    r = report_file(str(p))
    assert sorted(r.Symbol) == ["aec-a", "aec-b"]               # aec-c is before maturity: a mark


RESULTS = data("derived", "results.parquet")


@pytest.mark.skipif(not os.path.exists(RESULTS), reason="no built results table")
def test_built_results() -> None:
    r = pd.read_parquet(RESULTS)
    assert r.slug.is_unique
    assert set(r.source) <= {"report", "markets"}
    assert r.clean.mean() > 0.9
