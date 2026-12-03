"""The organisation's current day, the day relative date ranges count back from."""

from __future__ import annotations

from datetime import UTC, date, datetime
from zoneinfo import ZoneInfo


def today_in(timezone: str, *, now: datetime | None = None) -> date:
    """Return the current date in an IANA timezone.

    Args:
        timezone: The IANA timezone name, such as ``Europe/Berlin``.
        now: The instant to read the date at, timezone-aware; ``None`` for the current instant.

    Returns:
        The date ``now`` falls on in that timezone.
    """
    return (now or datetime.now(UTC)).astimezone(ZoneInfo(timezone)).date()
