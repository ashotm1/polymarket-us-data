"""The market_info table keeps the first save's fee and the latest save's status."""
import gzip
import json
from pathlib import Path

import pytest

import derive.market_info as mi


def market(status: str, fee: float) -> dict:
    return {"slug": "aec-atp-aaa-bbb-2026-11-14", "id": "1", "status": status, "feeCoefficient": fee,
            "marketType": "moneyline", "outcomes": '["A", "B"]', "outcomePrices": '["1", "0"]',
            "marketSides": [{"long": True, "team": {"name": "A"}}, {"long": False, "team": {"name": "B"}}]}


def test_first_fee_latest_status(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    raw = tmp_path / "raw"
    raw.mkdir()
    with gzip.open(raw / "2026-11-14.jsonl.gz", "at") as f:
        f.write(json.dumps({"recv": 100.0, "slug": "aec-atp-aaa-bbb-2026-11-14",
                            "market": market("MARKET_STATUS_OPEN", 0.0695)}) + "\n")
    with gzip.open(raw / "2026-11-15.jsonl.gz", "at") as f:
        f.write(json.dumps({"recv": 200.0, "slug": "aec-atp-aaa-bbb-2026-11-14",
                            "market": market("MARKET_STATUS_RESOLVED", 0.095)}) + "\n")
    monkeypatch.setattr(mi, "RAW", str(raw))
    monkeypatch.setattr(mi, "OUT", str(tmp_path / "out.parquet"))
    t = mi.build()
    assert len(t) == 1
    r = t.iloc[0]
    assert r.status == "RESOLVED" and r.fee_coefficient == 0.095           # latest save
    assert r.fee_coefficient_first == 0.0695 and r.fee_read_at == 100.0    # first save
    assert r.yes_team == "A" and r.sport == "tennis"
