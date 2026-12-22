"""The dated fee schedule."""
import math

import pandas as pd
import pytest

from derive.fees import current, fee_at, net_fee_at


def t(s: str) -> float:
    return pd.Timestamp(s, tz="UTC").timestamp()


def test_fee_at_by_sport_and_date() -> None:
    assert fee_at("tennis", t("2026-10-20 12:00")) == 0.0695
    assert fee_at("table tennis", t("2026-10-20 12:00")) == 0.10
    assert fee_at("table-tennis", t("2026-10-20 12:00")) == 0.10          # the score feed's spelling
    assert fee_at("table tennis", t("2026-10-01 12:00")) == 0.0695
    assert fee_at("esports", t("2026-11-10 00:00")) == 0.095
    assert fee_at("tennis", t("2026-11-07 06:00")) == 0.095              # a change's start is inclusive


def test_fee_at_gaps_and_unknown_sports() -> None:
    assert math.isnan(fee_at("tennis", t("2026-11-06 20:00")))           # between the last old and first new fill
    assert math.isnan(fee_at("table tennis", t("2026-10-06 00:00")))
    assert math.isnan(fee_at("curling", t("2026-10-20 00:00")))
    assert math.isnan(fee_at("tennis", t("2026-11-21 20:00")))
    assert current("tennis") == 0.0695 and math.isnan(current("curling"))


def test_net_fee_takes_off_the_rebate_while_it_runs() -> None:
    for sport in ("tennis", "table-tennis", "esports"):
        assert fee_at(sport, t("2026-12-01 00:00")) == 0.0695
        assert net_fee_at(sport, t("2026-12-01 00:00")) == pytest.approx(0.02085)
    assert net_fee_at("tennis", t("2026-11-21 05:30")) == pytest.approx(0.0285)      # still 0.095, already paid back
    assert net_fee_at("tennis", t("2026-11-20 00:00")) == 0.095                      # before the rebate
    assert net_fee_at("tennis", t("2027-01-01 05:00")) == 0.0695                     # after it
