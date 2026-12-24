"""Settlements from the daily market report, and the built table where data/ exists."""
import os
from pathlib import Path

import pandas as pd
import pytest

from derive import data
from derive.results import report_file, with_windows


def test_report_file_keeps_rows_on_or_after_maturity(tmp_path: Path) -> None:
    p = tmp_path / "report.csv.gz"
    pd.DataFrame({"Business Date": ["2026-11-01", "2026-11-01", "2026-11-01"],
                  "Symbol": ["aec-a", "aec-b", "aec-c"],
                  "Maturity Date": ["2026-11-01", "2026-10-30", "2026-11-05"],
                  "Settlement Price": [1.0, 0.5, 0.99],
                  "Open Interest": [1, 2, 3]}).to_csv(p, index=False)
    r = report_file(str(p))
    assert sorted(r.Symbol) == ["aec-a", "aec-b"]               # aec-c is before maturity: a mark


def test_the_up_down_windows_own_results_replace_the_reports(tmp_path: Path) -> None:
    out = pd.DataFrame({"slug": ["aec-a", "cpc-btc-updown-1d-2026-12-22-2200z"], "result_yes": [1.0, 0.45],
                        "source": "report", "report_date": "2026-12-23"})
    path = tmp_path / "windows.parquet"
    assert with_windows(out, str(path)) is out                       # not built yet
    pd.DataFrame({"slug": ["cpc-btc-updown-1d-2026-12-22-2200z", "cpc-btc-updown-5m-2026-12-24-1045z"],
                  "result_yes": [1.0, None]}).to_parquet(path)
    r = with_windows(out, str(path))
    assert list(zip(r.slug, r.result_yes, r.source)) == [
        ("aec-a", 1.0, "report"), ("cpc-btc-updown-1d-2026-12-22-2200z", 1.0, "updown")]


RESULTS = data("derived", "results.parquet")


@pytest.mark.skipif(not os.path.exists(RESULTS), reason="no built results table")
def test_built_results() -> None:
    r = pd.read_parquet(RESULTS)
    assert r.slug.is_unique
    assert set(r.source) <= {"report", "markets", "updown"}
    assert r.clean.mean() > 0.9
