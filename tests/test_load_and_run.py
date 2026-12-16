"""Database tests: re-runs must not duplicate, and the full run works end to end."""

import csv

import pytest

from conftest import CONFIG, SCRAPED_AT, fixture_bytes, mutate_rows, raw_for, request_for
from flow_pipeline import load, run as run_module
from flow_pipeline.adapters import Adapter
from flow_pipeline.adapters.quorum import parse_postings
from flow_pipeline.normalize import normalize
from flow_pipeline.records import Direction

pytestmark = pytest.mark.db


def rows_from(name, direction):
    request = request_for(direction)
    return [
        normalize(r, request, CONFIG, "raw/test.json", SCRAPED_AT).row
        for r in parse_postings(fixture_bytes(name))
    ]


def count(conn):
    return conn.execute("SELECT count(*) FROM pipeline.flow_raw").fetchone()[0]


def test_loading_twice_does_not_duplicate(db):
    rows = rows_from("2026-12-14_timely_receipt.json", Direction.RECEIPT)

    first = load.upsert_rows(db, rows)
    db.commit()
    second = load.upsert_rows(db, rows)
    db.commit()

    assert (first.inserted, first.updated, first.unchanged) == (8, 0, 0)
    assert (second.inserted, second.updated, second.unchanged) == (0, 0, 8)
    assert count(db) == 8


def test_changed_value_updates_in_place_and_moves_load_date(db):
    rows = rows_from("2026-12-14_timely_receipt.json", Direction.RECEIPT)
    load.upsert_rows(db, rows)
    db.commit()
    before = db.execute(
        "SELECT flow_uuid, load_date FROM pipeline.flow_raw WHERE loc = '010137'"
    ).fetchone()

    rows[0] = {**rows[0], "scheduled_quantity": 999.0}  # 010137 is the first row
    rows[0]["operationally_available"] = 64001.0
    result = load.upsert_rows(db, rows)
    db.commit()

    after = db.execute(
        "SELECT flow_uuid, load_date, scheduled_quantity FROM pipeline.flow_raw WHERE loc = '010137'"
    ).fetchone()
    assert (result.inserted, result.updated, result.unchanged) == (0, 1, 7)
    assert after[0] == before[0]  # same row, updated in place
    assert after[1] > before[1]
    assert after[2] == 999.0
    assert count(db) == 8


def test_new_scrape_time_alone_is_not_a_change(db):
    rows = rows_from("2026-12-14_timely_receipt.json", Direction.RECEIPT)
    load.upsert_rows(db, rows)
    db.commit()
    rescraped = [{**r, "file_name": "raw/other_run.json"} for r in rows]
    assert load.upsert_rows(db, rescraped).unchanged == 8


# ----------------------------------------------------------- end to end
class FixtureAdapter(Adapter):
    """Serves saved responses instead of calling the site."""

    def __init__(self, receipt_body: bytes):
        super().__init__(CONFIG, session=object())
        self.bodies = {
            Direction.RECEIPT: receipt_body,
            Direction.DELIVERY: fixture_bytes("2026-12-14_timely_delivery.json"),
        }

    def cycles(self):
        return ["Timely"]

    def fetch(self, request):
        return raw_for(self.bodies[request.direction], request)

    def parse(self, raw):
        return parse_postings(raw.body)


def run_with(monkeypatch, tmp_path, receipt_body):
    monkeypatch.setattr(run_module, "build_adapter", lambda key: FixtureAdapter(receipt_body))
    return run_module.run(
        ["bbt_alatenn"], [request_for(Direction.RECEIPT).gas_day], tmp_path, request_delay=0
    )


def test_full_run_twice_loads_once_and_logs_each_unit(db, monkeypatch, tmp_path):
    body = fixture_bytes("2026-12-14_timely_receipt.json")
    assert run_with(monkeypatch, tmp_path, body) == 0
    assert run_with(monkeypatch, tmp_path, body) == 0

    assert count(db) == 70  # 8 receipt + 62 delivery, not 140
    log_rows = db.execute(
        "SELECT direction, status, rows_fetched, rows_inserted, rows_unchanged "
        "FROM pipeline.run_log ORDER BY run_log_id"
    ).fetchall()
    assert log_rows == [
        ("receipt", "ok", 8, 8, 0),
        ("delivery", "ok", 62, 62, 0),
        ("receipt", "ok", 8, 0, 8),
        ("delivery", "ok", 62, 0, 62),
    ]
    raw_files = sorted(p.name for p in (tmp_path / "raw").rglob("*.json"))
    assert raw_files == ["timely_delivery.json", "timely_delivery.json", "timely_receipt.json", "timely_receipt.json"]


def test_bad_rows_go_to_the_reject_file_and_good_rows_still_load(db, monkeypatch, tmp_path):
    body = mutate_rows(
        "2026-12-14_timely_receipt.json",
        {
            0: {"OprCapQty": -100.0},
            1: {"LocId": None},
            2: {"TotalSchdQty": "lots"},
        },
    )
    assert run_with(monkeypatch, tmp_path, body) == 0

    assert count(db) == 70 - 3
    rejects = list(csv.DictReader(next((tmp_path / "rejects").glob("rejects_*.csv")).open()))
    reasons = sorted(r["reasons"] for r in rejects)
    assert reasons == [
        "missing key column loc",
        "operating_capacity is negative (-100.0)",
        "scheduled_quantity: not a number (got 'lots')",
    ]
    logged = db.execute(
        "SELECT rows_fetched, rows_inserted, rows_rejected FROM pipeline.run_log WHERE direction = 'receipt'"
    ).fetchone()
    assert logged == (8, 5, 3)


def test_a_failing_unit_is_logged_and_the_run_continues(db, monkeypatch, tmp_path):
    assert run_with(monkeypatch, tmp_path, b"<html>blocked</html>") == 1  # exit code 1

    statuses = dict(db.execute("SELECT direction, status FROM pipeline.run_log").fetchall())
    assert statuses == {"receipt": "failed", "delivery": "ok"}
    error = db.execute("SELECT error FROM pipeline.run_log WHERE status = 'failed'").fetchone()[0]
    assert error.startswith("source format changed")
    assert count(db) == 62


def test_duplicate_row_in_one_response_is_rejected_not_loaded_twice(db, monkeypatch, tmp_path):
    import json

    pages = json.loads(fixture_bytes("2026-12-14_timely_receipt.json"))
    pages[0]["Data"].append(dict(pages[0]["Data"][0]))  # site posts 010137 twice
    pages[0]["Total"] += 1
    assert run_with(monkeypatch, tmp_path, json.dumps(pages).encode()) == 0

    assert count(db) == 70
    rejects = list(csv.DictReader(next((tmp_path / "rejects").glob("rejects_*.csv")).open()))
    assert [(r["loc"], r["reasons"]) for r in rejects] == [
        ("010137", "duplicate natural key within this response")
    ]


def test_failed_unit_records_the_raw_file_that_broke(db, monkeypatch, tmp_path):
    run_with(monkeypatch, tmp_path, b"<html>blocked</html>")
    raw_file = db.execute("SELECT raw_file FROM pipeline.run_log WHERE status = 'failed'").fetchone()[0]
    assert raw_file.endswith("timely_receipt.json")
    assert (tmp_path / raw_file).read_bytes() == b"<html>blocked</html>"


def test_pipeline_that_cannot_list_cycles_is_logged_as_failed(db, monkeypatch, tmp_path):
    class DownAdapter(FixtureAdapter):
        def cycles(self):
            raise ConnectionError("site unreachable")

    monkeypatch.setattr(run_module, "build_adapter", lambda key: DownAdapter(b""))
    gas_day = request_for(Direction.RECEIPT).gas_day
    assert run_module.run(["bbt_alatenn"], [gas_day], tmp_path, request_delay=0) == 1

    logged = db.execute("SELECT gas_day, cycle_desc, status, error FROM pipeline.run_log").fetchall()
    assert logged == [(gas_day, "(all)", "failed", "could not list cycles: ConnectionError: site unreachable")]


def test_each_run_writes_only_its_own_log_file(db, monkeypatch, tmp_path, caplog):
    caplog.set_level("INFO")  # main() sets INFO; tests call run() directly
    body = fixture_bytes("2026-12-14_timely_receipt.json")
    run_with(monkeypatch, tmp_path, body)
    run_with(monkeypatch, tmp_path, body)
    logs = sorted((tmp_path / "logs").glob("run_*.log"))
    assert len(logs) == 2
    for path in logs:
        assert path.read_text().count("run start") == 1
