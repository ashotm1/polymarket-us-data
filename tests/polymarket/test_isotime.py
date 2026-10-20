"""Exchange timestamps."""
import pytest

from polymarket.isotime import iso_datetime, iso_micros, iso_time, server_time, try_iso_time


def test_iso_micros_is_exact_and_truncates_nanoseconds() -> None:
    assert iso_micros("2026-10-17T09:33:37.097787058Z") == 1792229617_097787
    assert iso_micros("2026-10-17T09:33:37.0977879999Z") == 1792229617_097787
    assert iso_micros("2026-10-17T09:33:37.1Z") == 1792229617_100000
    assert iso_micros("2026-10-17T09:33:37Z") == 1792229617_000000
    assert iso_micros("2026-10-17T09:33:37") == 1792229617_000000            # no zone: UTC
    assert iso_micros(None) is None and iso_micros("") is None


def test_iso_time_strict_and_lenient() -> None:
    assert iso_time("2026-10-17T09:33:37.5Z") == 1792229617.5
    iso = iso_datetime("2026-10-17T09:33:37.5+02:00")
    assert iso is not None and iso.timestamp() == 1792229617.5 - 7200
    with pytest.raises(ValueError):
        iso_time("not a time")
    assert try_iso_time("not a time") is None and try_iso_time(None) is None and try_iso_time(5) is None
    assert try_iso_time("2026-10-17T09:33:37Z") == 1792229617.0


def test_server_time_keeps_microseconds() -> None:
    assert server_time("2026-10-17T09:33:37.097787058Z") == pytest.approx(1792229617.097787)
    assert server_time(None) == 0.0
