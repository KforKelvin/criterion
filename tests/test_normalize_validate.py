from datetime import date, datetime

import pytest

from conftest import CONFIG, SCRAPED_AT, fixture_bytes, request_for
from flow_pipeline.adapters.quorum import parse_postings
from flow_pipeline.normalize import normalize
from flow_pipeline.records import Direction, SourceRecord
from flow_pipeline.validate import validate

RECEIPT = request_for(Direction.RECEIPT)


def corinth() -> SourceRecord:
    records = parse_postings(fixture_bytes("2026-12-14_timely_receipt.json"))
    return next(r for r in records if r.loc == "010137")


def norm(record, request=RECEIPT):
    return normalize(record, request, CONFIG, "raw/run/x.json", SCRAPED_AT)


def check(record, request=RECEIPT):
    result = norm(record, request)
    assert result.errors == [], result.errors
    return validate(result.row, request, CONFIG.tsp)


# ---------------------------------------------------------------- mapping
def test_maps_a_real_row_to_flow_raw_columns():
    row = norm(corinth()).row
    assert row["tsp"] == "006900773"
    assert row["tsp_short"] == "ATN"
    assert row["tsp_name"] == "BBT (AlaTenn), LLC"
    assert row["eff_gas_day"] == date(2026, 12, 14)
    assert row["eff_gas_day_time"] == "09:00:00"
    assert row["end_eff_gas_day"] == date(2026, 12, 15)
    assert row["cycle_id"] == 1 and row["cycle_desc"] == "Timely"
    assert row["date_cycle_id"] == 202612141
    assert row["loc"] == "010137"
    assert row["loc_key"] == "006900773-010137"
    assert (row["flow_id"], row["flow_short"], row["tsq_sign"]) == (1, "Receipt", 1)
    assert row["loc_qti_short"] == "RPQ"
    assert row["cap_type_desc"] == "Operationally Available"
    assert row["operating_capacity"] == 65000.0
    assert row["scheduled_quantity"] == 504.0
    assert row["operationally_available"] == 64496.0
    assert row["scrape_date"] == datetime(2026, 12, 15, 21, 53, 44)
    assert row["file_name"] == "raw/run/x.json"


def test_intraday_3_gets_canonical_id_5():
    record = corinth()
    record.cycle = "Intraday 3"
    assert norm(record).row["cycle_id"] == 5


def test_whole_fixtures_pass_validation():
    for name, direction in (
        ("2026-12-14_timely_receipt.json", Direction.RECEIPT),
        ("2026-12-14_timely_delivery.json", Direction.DELIVERY),
    ):
        for record in parse_postings(fixture_bytes(name)):
            assert check(record, request_for(direction)).ok


# ------------------------------------------------------ type conversion
@pytest.mark.parametrize(
    "value, expected",
    [("1,234", 1234.0), ("  42 ", 42.0), (7, 7.0), (None, None), ("", None)],
)
def test_number_conversion(value, expected):
    record = corinth()
    record.scheduled_quantity = value
    assert norm(record).row["scheduled_quantity"] == expected


@pytest.mark.parametrize("value", ["abc", "12abc", True, float("nan"), [1]])
def test_bad_numbers_are_errors(value):
    record = corinth()
    record.operating_capacity = value
    result = norm(record)
    assert result.row is None
    assert any("operating_capacity" in e for e in result.errors)


def test_bad_date_is_an_error():
    record = corinth()
    record.gas_day = "14th of December"
    assert any("eff_gas_day: not a date" in e for e in norm(record).errors)


def test_unknown_cycle_and_direction_are_errors():
    record = corinth()
    record.cycle = "Intraday 9"
    record.direction = "X"
    errors = norm(record).errors
    assert any("unknown cycle" in e for e in errors)
    assert any("unknown direction" in e for e in errors)


# -------------------------------------------------------------- rejects
def test_negative_capacity_is_rejected():
    record = corinth()
    record.operating_capacity = -5
    verdict = check(record)
    assert not verdict.ok
    assert "operating_capacity is negative (-5.0)" in verdict.rejects


def test_missing_location_is_rejected():
    record = corinth()
    record.loc = None
    assert "missing key column loc" in check(record).rejects


def test_missing_available_capacity_is_rejected():
    record = corinth()
    record.operationally_available = None
    assert "missing operationally_available" in check(record).rejects


def test_row_for_another_gas_day_is_rejected():
    record = corinth()
    record.gas_day = "2026-12-13T00:00:00"
    assert any("not the requested 2026-12-14" in r for r in check(record).rejects)


def test_row_for_another_direction_is_rejected():
    # The site ignoring our direction filter must not mislabel rows.
    assert any("not the requested delivery" in r for r in check(corinth(), request_for(Direction.DELIVERY)).rejects)


def test_row_for_another_pipeline_is_rejected():
    record = corinth()
    record.tsp = "123456789"
    assert any("not the expected 006900773" in r for r in check(record).rejects)


def test_value_too_long_for_column_is_rejected():
    record = corinth()
    record.loc_name = "x" * 151
    assert "loc_name longer than 150 characters (151)" in check(record).rejects


# ---------------------------------------------------------------- flags
def test_scheduled_above_capacity_is_flagged_not_rejected():
    # Real posting on 12/14 Timely: loc 020070 has capacity 0, scheduled 811, available 0.
    record = corinth()
    record.operating_capacity, record.scheduled_quantity, record.operationally_available = 0, 811, 0
    verdict = check(record)
    assert verdict.ok
    assert verdict.flags == ["scheduled_quantity 811 exceeds operating_capacity 0"]


def test_available_that_does_not_add_up_is_flagged():
    record = corinth()
    record.operationally_available = 60000
    verdict = check(record)
    assert verdict.ok
    assert any("!= operating_capacity - scheduled_quantity" in f for f in verdict.flags)


def test_clean_row_has_no_flags():
    assert check(corinth()).flags == []


def test_quorum_object_id_is_not_used_as_nomination_id():
    # Quorum's ObjectID looked stable across two requests seconds apart, but a
    # day later the site returns new ObjectIDs for the same rows. Storing it
    # made every re-run "change" every row.
    record = corinth()  # parsed from a real response that has an ObjectID
    assert record.source_row_id is None
    assert norm(record).row["nomination_id"] is None
