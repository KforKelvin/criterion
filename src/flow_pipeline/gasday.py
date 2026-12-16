"""Gas day arithmetic.

A NAESB gas day runs 9:00 a.m. to 9:00 a.m. Central Clock Time, so at 8 a.m.
Central on Dec 15 the current gas day is still Dec 14.
"""

from __future__ import annotations

from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo

CENTRAL = ZoneInfo("America/Chicago")
GAS_DAY_START_HOUR = 9


def current_gas_day(now: datetime | None = None) -> date:
    now = (now or datetime.now(tz=CENTRAL)).astimezone(CENTRAL)
    return (now - timedelta(hours=GAS_DAY_START_HOUR)).date()


def last_gas_days(count: int, now: datetime | None = None) -> list[date]:
    """The current gas day and the count-1 before it, oldest first."""
    if count < 1:
        raise ValueError("count must be at least 1")
    today = current_gas_day(now)
    return [today - timedelta(days=offset) for offset in range(count - 1, -1, -1)]
