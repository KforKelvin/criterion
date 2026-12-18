"""Part 3 sync: the Postgres export, the column lists, and the reconciliation.

The Snowflake half (PUT, COPY, the merge procedure) needs a live account, so
it is checked by running the sync for real; see README "How I verified Part 3".
"""

from __future__ import annotations

import csv
import gzip
import io
import re
from datetime import date, datetime, timedelta
from pathlib import Path

import pytest

from flow_pipeline.sync.columns import SYNC_COLUMNS
from flow_pipeline.sync.export import export_changes
from flow_pipeline.sync.reconcile import compare

SNOWFLAKE_SQL = (Path(__file__).resolve().parents[1] / "sql" / "snowflake" / "001_setup.sql").read_text()


def _table_columns(name: str) -> list[str]:
    body = SNOWFLAKE_SQL.split(f"CREATE TABLE IF NOT EXISTS {name} (")[1].split("\n);")[0]
    return [re.match(r"\s*(\w+)", line).group(1) for line in body.splitlines() if line.strip()]


# ------------------------------------------------------------ column lists
def test_snowflake_tables_have_every_flow_raw_column_in_order():
    expected = [c.upper() for c in SYNC_COLUMNS]
    assert _table_columns("FLOW_RAW_STAGING")[: len(expected)] == expected
    assert _table_columns("FLOW_RAW")[: len(expected)] == expected


def test_merge_procedure_inserts_every_column():
    insert = SNOWFLAKE_SQL.split("WHEN NOT MATCHED THEN INSERT (")[1].split(")")[0]
    inserted = [c.strip() for c in insert.replace("\n", " ").split(",")]
    assert inserted[: len(SYNC_COLUMNS)] == [c.upper() for c in SYNC_COLUMNS]


@pytest.mark.db
def test_sync_columns_match_the_postgres_table(db):
    actual = [r[0] for r in db.execute(
        "SELECT column_name FROM information_schema.columns"
        " WHERE table_schema = 'pipeline' AND table_name = 'flow_raw' ORDER BY ordinal_position"
    )]
    assert list(SYNC_COLUMNS) == actual


# ------------------------------------------------------------------ export
def _insert(db, loc: str, load_date: datetime, loc_name: str | None = "Name") -> None:
    db.execute(
        "INSERT INTO pipeline.flow_raw (tsp, eff_gas_day, cycle_id, loc, flow_id, cap_type_desc,"
        " loc_name, operating_capacity, load_date)"
        " VALUES ('006900773', '2026-12-14', 1, %s, 1, 'Operationally Available', %s, 100, %s)",
        (loc, loc_name, load_date),
    )
    db.commit()


def _read(path: Path) -> list[dict]:
    with gzip.open(path, "rt", newline="") as f:
        return list(csv.DictReader(f))


T0 = datetime(2026, 12, 18, 12, 0, 0)


@pytest.mark.db
def test_first_sync_exports_every_row_with_the_full_header(db, tmp_path):
    _insert(db, "A", T0)
    _insert(db, "B", T0 + timedelta(hours=1))

    exp = export_changes(db, None, timedelta(minutes=15), tmp_path / "x.csv.gz")

    rows = _read(exp.path)
    assert exp.rows == 2 and [r["loc"] for r in rows] == ["A", "B"]
    assert list(rows[0].keys()) == list(SYNC_COLUMNS)
    assert exp.max_load_date == T0 + timedelta(hours=1)


@pytest.mark.db
def test_later_sync_exports_only_rows_past_the_watermark_minus_overlap(db, tmp_path):
    _insert(db, "old", T0 - timedelta(hours=2))     # synced long ago
    _insert(db, "late", T0 - timedelta(minutes=5))  # committed late, inside the overlap
    _insert(db, "new", T0 + timedelta(minutes=30))

    exp = export_changes(db, T0, timedelta(minutes=15), tmp_path / "x.csv.gz")

    assert sorted(r["loc"] for r in _read(exp.path)) == ["late", "new"]
    assert exp.rows == 2 and exp.since == T0 - timedelta(minutes=15)


@pytest.mark.db
def test_nothing_new_gives_an_empty_export(db, tmp_path):
    _insert(db, "A", T0)
    exp = export_changes(db, T0 + timedelta(hours=1), timedelta(minutes=15), tmp_path / "x.csv.gz")
    assert exp.rows == 0 and _read(exp.path) == []


@pytest.mark.db
def test_null_and_empty_string_stay_different_in_the_file(db, tmp_path):
    # Snowflake's FLOW_CSV format reads an unquoted empty field as NULL and a
    # quoted "" as an empty string; the export has to write them that way.
    _insert(db, "null", T0, loc_name=None)
    _insert(db, "empty", T0 + timedelta(seconds=1), loc_name="")

    exp = export_changes(db, None, timedelta(minutes=15), tmp_path / "x.csv.gz")

    lines = gzip.open(exp.path, "rt").read().splitlines()[1:]
    loc_name = SYNC_COLUMNS.index("loc_name")
    cells = [next(csv.reader(io.StringIO(line))) for line in lines]
    raw = {c[SYNC_COLUMNS.index("loc")]: line for c, line in zip(cells, lines)}
    assert cells[0][loc_name] == "" and ',"",' in raw["empty"] and ',"",' not in raw["null"]


# ---------------------------------------------------------- reconciliation
D = date(2026, 12, 14)


def test_identical_sides_reconcile():
    rows = [("006900773", D, 70, 1.0, 2.0, 3.0, 4.0)]
    assert compare(rows, list(rows)) == []


def test_float_noise_in_totals_is_not_a_difference():
    assert compare([("t", D, 2, 0.1 + 0.2, 0, 0, 0)], [("t", D, 2, 0.3, 0, 0, 0)]) == []


def test_count_and_total_differences_are_reported():
    diffs = compare([("t", D, 70, 1, 2, 3, 4)], [("t", D, 69, 1, 2, 3.5, 4)])
    assert [(d.measure, d.postgres, d.snowflake) for d in diffs] == [
        ("rows", 70, 69), ("scheduled_quantity", 3, 3.5)]


def test_a_gas_day_on_one_side_only_is_reported():
    diffs = compare([("t", D, 70, 1, 2, 3, 4)], [])
    assert [(d.gas_day, d.measure) for d in diffs] == [(D, "missing in snowflake")]
