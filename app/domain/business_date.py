"""Pure business-date derivation and 02:00 local cutoff arithmetic."""

from __future__ import annotations

from datetime import date, datetime, time, timedelta, timezone
from zoneinfo import ZoneInfo


def _require_aware(dt: datetime) -> datetime:
    if dt.tzinfo is None or dt.utcoffset() is None:
        raise ValueError("Timestamp must be timezone-aware")
    return dt


def derive_business_date(
    occurred_at: datetime,
    timezone_name: str,
    cutoff_minute: int = 120,
) -> date:
    """Derive economic business date from UTC occurred_at, IANA timezone, and local cutoff.

    Local times at or after the cutoff (default 02:00) belong to that local calendar date;
    local times strictly before the cutoff belong to the previous calendar date.
    """
    if not (0 <= cutoff_minute < 1440):
        raise ValueError(f"cutoff_minute must be in [0, 1440), got {cutoff_minute}")

    aware = _require_aware(occurred_at)
    tz = ZoneInfo(timezone_name)
    local_dt = aware.astimezone(tz)

    cutoff_hour, cutoff_rem = divmod(cutoff_minute, 60)
    cutoff_time = time(hour=cutoff_hour, minute=cutoff_rem, second=0, microsecond=0)

    if local_dt.timetz().replace(tzinfo=None) >= cutoff_time:
        return local_dt.date()
    return local_dt.date() - timedelta(days=1)


def compute_close_instant_utc(
    business_date: date,
    timezone_name: str,
    cutoff_minute: int = 120,
) -> datetime:
    """Compute the UTC instant when business_date closes (cutoff on calendar date D+1).

    DST boundary policy:
    - Nonexistent cutoff (spring-forward gap, e.g. America/New_York 2026-03-08 02:00):
      resolves to the first valid instant after the DST gap (03:00 EDT / 07:00 UTC).
    - Ambiguous cutoff (fall-back overlap, e.g. Europe/Berlin 2026-10-25 02:00):
      resolves to the first occurrence (fold=0, 02:00 CEST / 00:00 UTC).
    """
    if not (0 <= cutoff_minute < 1440):
        raise ValueError(f"cutoff_minute must be in [0, 1440), got {cutoff_minute}")

    tz = ZoneInfo(timezone_name)
    close_local_date = business_date + timedelta(days=1)
    cutoff_hour, cutoff_rem = divmod(cutoff_minute, 60)
    local_close = datetime(
        close_local_date.year,
        close_local_date.month,
        close_local_date.day,
        cutoff_hour,
        cutoff_rem,
        0,
        0,
        tzinfo=tz,
        fold=0,
    )
    return local_close.astimezone(timezone.utc)


def latest_due_business_date(
    decision_at: datetime,
    timezone_name: str,
    cutoff_minute: int = 120,
) -> date:
    """Return the latest business date D whose scheduled close instant <= decision_at."""
    active_date = derive_business_date(decision_at, timezone_name, cutoff_minute)
    return active_date - timedelta(days=1)
