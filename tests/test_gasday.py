from datetime import date, datetime

import pytest

from flow_pipeline.gasday import CENTRAL, current_gas_day, last_gas_days


def central(*args):
    return datetime(*args, tzinfo=CENTRAL)


def test_gas_day_starts_at_9am_central():
    assert current_gas_day(central(2026, 12, 15, 8, 59)) == date(2026, 12, 14)
    assert current_gas_day(central(2026, 12, 15, 9, 0)) == date(2026, 12, 15)


def test_other_timezones_are_converted():
    # 14:30 UTC on Dec 15 is 08:30 Central, still gas day Dec 14.
    from datetime import timezone

    assert current_gas_day(datetime(2026, 12, 15, 14, 30, tzinfo=timezone.utc)) == date(2026, 12, 14)


def test_last_three_gas_days_oldest_first():
    assert last_gas_days(3, central(2026, 12, 15, 10, 0)) == [
        date(2026, 12, 13),
        date(2026, 12, 14),
        date(2026, 12, 15),
    ]


def test_count_must_be_positive():
    with pytest.raises(ValueError):
        last_gas_days(0)
