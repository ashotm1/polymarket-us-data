"""The dated fee schedule."""
import math

import pandas as pd

from derive.fees import current, fee_at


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
    assert current("tennis") == 0.095 and math.isnan(current("curling"))
