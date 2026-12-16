"""Tallgrass (TIGT) adapter, tested on downloads saved from the Point Capacity page.

Expected values are read from the raw file text, e.g. the line for location
12001 in 2026-12-12_timely_delivery.txt:
302 | 828257431 | TALLGRASS INTERSTATE GAS TRANSMISSION, LLC | 12/12/2026 12:00:00 AM | 1 | Timely
| 5882 | 12001 | BHE/TIGT GOODLAND TBS SHERMAN | N | 180 | 13000 | 0 | 3924 | 5213 | 13000 | 7787 | N
| 12/11/2026 | 17:18:03 | Y | |
"""

from datetime import date
from pathlib import Path

import pytest

from conftest import raw_for
from flow_pipeline.adapters import PipelineConfig
from flow_pipeline.adapters.tallgrass import TallgrassFileAdapter
from flow_pipeline.records import Direction, FetchRequest

FIXTURES = Path(__file__).parent / "fixtures" / "tallgrass"
GAS_DAY = date(2026, 12, 12)

CONFIG = PipelineConfig(
    key="tallgrass_tigt",
    adapter="tallgrass_file",
    tsp="828257431",
    tsp_short="TIG",
    tsp_name="Tallgrass Interstate Gas Transmission, LLC",
    options={"source_dir": str(FIXTURES)},
)


def request(direction, cycle="Timely", gas_day=GAS_DAY):
    return FetchRequest("tallgrass_tigt", gas_day, cycle, direction)


def parse(direction, cycle="Timely"):
    adapter = TallgrassFileAdapter(CONFIG)
    return adapter.parse(adapter.fetch(request(direction, cycle)))


def test_parses_a_saved_delivery_download():
    records = parse(Direction.DELIVERY)
    assert len(records) == 246

    goodland = next(r for r in records if r.loc == "12001")
    assert goodland.loc_name == "BHE/TIGT GOODLAND TBS SHERMAN"
    assert goodland.tsp == "828257431"
    assert goodland.cycle == "Timely"
    assert goodland.gas_day == "12/12/2026 12:00:00 AM"
    assert goodland.design_capacity == "13000"
    assert goodland.operating_capacity == "13000"
    assert goodland.unsubscribed_capacity == "3924"
    assert goodland.operationally_available == "7787"
    assert goodland.posted_at == "12/11/2026 17:18:03"
    assert goodland.loc_segment == "180"
    assert goodland.bidirectional == "N"


def test_scheduled_quantity_is_the_net_scheduled_column():
    # SCHD_QTY is 0 here; NET_SCHD_QTY (5213) is the one that makes
    # operating capacity - scheduled = available (13000 - 5213 = 7787).
    goodland = next(r for r in parse(Direction.DELIVERY) if r.loc == "12001")
    assert goodland.scheduled_quantity == "5213"


def test_direction_comes_from_the_request_because_the_file_has_none():
    assert {r.direction for r in parse(Direction.DELIVERY)} == {"D"}
    assert {r.direction for r in parse(Direction.RECEIPT)} == {"R"}


def test_a_gas_day_with_no_saved_download_fails_clearly():
    from flow_pipeline.adapters.tallgrass import SourceFileMissing

    adapter = TallgrassFileAdapter(CONFIG)
    with pytest.raises(SourceFileMissing, match="no saved download"):
        adapter.fetch(request(Direction.DELIVERY, gas_day=date(2026, 12, 1)))


def test_a_renamed_column_fails_the_whole_file():
    from flow_pipeline.adapters import SourceFormatError

    body = (FIXTURES / "2026-12-12_timely_delivery.txt").read_bytes().replace(b"NET_SCHD_QTY", b"NET_SCHEDULED", 1)
    with pytest.raises(SourceFormatError, match="NET_SCHD_QTY"):
        TallgrassFileAdapter(CONFIG).parse(raw_for(body, request(Direction.DELIVERY)))


def test_an_html_page_saved_by_mistake_fails():
    from flow_pipeline.adapters import SourceFormatError

    with pytest.raises(SourceFormatError, match="missing columns"):
        TallgrassFileAdapter(CONFIG).parse(raw_for(b"<html><body>Point Capacity</body></html>", request(Direction.DELIVERY)))


def test_file_names_match_the_saved_downloads():
    adapter = TallgrassFileAdapter(CONFIG)
    assert adapter.path_for(request(Direction.RECEIPT, cycle="Intraday 1")).name == "2026-12-12_intraday_1_receipt.txt"


# ------------------------------------------- through the shared normalizer
from datetime import datetime, timezone

from flow_pipeline.normalize import normalize
from flow_pipeline.validate import validate

SCRAPED_AT = datetime(2026, 12, 16, 17, 0, tzinfo=timezone.utc)


def normalized(direction, cycle="Timely"):
    req = request(direction, cycle)
    out = []
    for record in parse(direction, cycle):
        result = normalize(record, req, CONFIG, "raw/x.txt", SCRAPED_AT)
        assert result.errors == [], (record.loc, result.errors)
        out.append((result.row, validate(result.row, req, CONFIG.tsp)))
    return out


def test_maps_a_real_row_to_flow_raw_columns():
    row = next(row for row, _ in normalized(Direction.DELIVERY) if row["loc"] == "12001")
    assert row["tsp"] == "828257431"
    assert row["tsp_short"] == "TIG"
    assert row["tsp_name"] == "TALLGRASS INTERSTATE GAS TRANSMISSION, LLC"
    assert row["eff_gas_day"] == date(2026, 12, 12)
    assert (row["cycle_id"], row["cycle_desc"]) == (1, "Timely")
    assert (row["post_date"], row["post_time"]) == (date(2026, 12, 11), "17:18:03")
    assert (row["flow_id"], row["flow_short"], row["loc_qti"]) == (2, "Delivery", "DPQ")
    assert row["loc_segment"] == "180"
    assert row["bidirectional"] == "N"
    assert row["design_capacity"] == 13000.0
    assert row["operating_capacity"] == 13000.0
    assert row["scheduled_quantity"] == 5213.0
    assert row["unsubscribed_capacity"] == 3924.0
    assert row["operationally_available"] == 7787.0
    assert row["loc_key"] == "828257431-12001"


def test_every_row_in_the_saved_files_passes_validation():
    for direction in Direction:
        results = normalized(direction)
        assert all(verdict.ok for _, verdict in results)
        # NET_SCHD_QTY adds up on every row, so nothing is flagged for it.
        assert not any("!= operating_capacity - scheduled_quantity" in f for _, v in results for f in v.flags)


def test_tallgrass_intra_day_spelling_maps_to_canonical_cycles():
    from flow_pipeline import cycles

    assert cycles.resolve("Intra-Day 1").cycle_id == 3
    assert cycles.resolve("Intra-Day 3").cycle_id == 5


# ------------------------------------------------- full run, real database
@pytest.mark.db
def test_full_run_loads_saved_files_once_and_flags_the_ones_not_saved(db, monkeypatch, tmp_path):
    from flow_pipeline import pipelines, run as run_module

    assert pipelines.PIPELINES["tallgrass_tigt"].adapter == "tallgrass_file"
    monkeypatch.setattr(run_module, "build_adapter", lambda key: TallgrassFileAdapter(CONFIG))

    for _ in range(2):  # the second run must add nothing
        exit_code = run_module.run(["tallgrass_tigt"], [GAS_DAY], tmp_path, request_delay=0)
        assert exit_code == 1  # only Timely is saved in the fixtures

    assert db.execute("SELECT count(*) FROM pipeline.flow_raw").fetchone()[0] == 246 + 73
    by_status = db.execute(
        "SELECT cycle_desc, direction, status, rows_inserted, rows_unchanged FROM pipeline.run_log "
        "WHERE status = 'ok' ORDER BY run_log_id"
    ).fetchall()
    assert by_status == [
        ("Timely", "receipt", "ok", 73, 0),
        ("Timely", "delivery", "ok", 246, 0),
        ("Timely", "receipt", "ok", 0, 73),
        ("Timely", "delivery", "ok", 0, 246),
    ]
    missing = db.execute("SELECT count(*), min(error) FROM pipeline.run_log WHERE status = 'failed'").fetchone()
    assert missing[0] == 2 * 8  # 4 unsaved cycles x 2 directions, per run
    assert "no saved download" in missing[1]


def test_a_row_with_more_cells_than_the_header_fails_the_whole_file():
    # e.g. a stray tab inside COMMENTS: silently dropping the extra cell, or
    # shifting values into the wrong columns, must not happen.
    from flow_pipeline.adapters import SourceFormatError

    lines = (FIXTURES / "2026-12-12_timely_delivery.txt").read_bytes().split(b"\r\n")
    lines[5] += b"\textra"
    with pytest.raises(SourceFormatError, match="more cells than the header"):
        TallgrassFileAdapter(CONFIG).parse(raw_for(b"\r\n".join(lines), request(Direction.DELIVERY)))
