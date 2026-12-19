"""Exchange timestamps ('2026-10-17T09:33:37.097787058Z') as datetimes, unix seconds or microseconds.

Shared by every reader of exchange times. datetime.fromisoformat reads
the 'Z' and the nine-digit fractions the exchange sends, keeping six digits
(truncated, not rounded: Python datetimes cannot hold nanoseconds). A time
with no zone is taken as UTC, which is what the exchange means.
"""
from datetime import datetime, timedelta, timezone

EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
MICROSECOND = timedelta(microseconds=1)


def iso_datetime(s: str | None) -> datetime | None:
    """None for a missing time; a malformed one raises ValueError."""
    if not s:
        return None
    t = datetime.fromisoformat(s)
    return t if t.tzinfo else t.replace(tzinfo=timezone.utc)


def iso_time(s: str | None) -> float | None:
    """Unix seconds, to the microsecond."""
    t = iso_datetime(s)
    return t.timestamp() if t else None


def iso_micros(s: str | None) -> int | None:
    """Unix microseconds as an exact integer (no float on the way)."""
    t = iso_datetime(s)
    return (t - EPOCH) // MICROSECOND if t else None


def try_iso_time(s: object) -> float | None:
    """iso_time for a value that may be malformed or not a string at all: None instead of an error."""
    try:
        return iso_time(s) if isinstance(s, str) else None
    except ValueError:
        return None


def server_time(s: str | None) -> float:
    """iso_time for a time the exchange always sends: 0.0 if it is missing."""
    return iso_time(s) or 0.0
