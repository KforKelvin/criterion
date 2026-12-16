"""The TXT -> CSV conversion tool for Tallgrass downloads."""

import csv
from pathlib import Path

import pytest

from flow_pipeline.tools.tallgrass_to_csv import convert_dir, convert_file

FIXTURES = Path(__file__).parent / "fixtures" / "tallgrass"
DELIVERY = FIXTURES / "2026-12-12_timely_delivery.txt"


def test_csv_has_the_same_cells_as_the_download(tmp_path):
    out = convert_file(DELIVERY, tmp_path / "out.csv")

    rows = list(csv.reader(out.open(newline="", encoding="utf-8")))
    assert len(rows) == 1 + 246
    assert rows[0][:4] == ["TSP_NO", "TSP_DUNS_NO", "TSP_NM", "GAS_DAY"]
    goodland = next(r for r in rows if r[7] == "12001")
    # Straight from the raw line; the comma in the pipeline name must survive.
    assert goodland[:9] == [
        "302", "828257431", "TALLGRASS INTERSTATE GAS TRANSMISSION, LLC",
        "12/12/2026 12:00:00 AM", "1", "Timely", "5882", "12001", "BHE/TIGT GOODLAND TBS SHERMAN",
    ]
    assert goodland[14:17] == ["5213", "13000", "7787"]  # NET_SCHD_QTY, OP_CAP_QTY, OPER_AVAIL_CAP_QTY


def test_converts_every_download_in_a_folder(tmp_path):
    written = convert_dir(FIXTURES, tmp_path)
    assert sorted(p.name for p in written) == [
        "2026-12-12_timely_delivery.csv",
        "2026-12-12_timely_receipt.csv",
    ]


def test_refuses_a_file_that_is_not_a_point_capacity_download(tmp_path):
    bad = tmp_path / "page.txt"
    bad.write_text("<html>saved the web page by mistake</html>")
    with pytest.raises(ValueError, match="not a Tallgrass Point Capacity download"):
        convert_file(bad, tmp_path / "page.csv")
    assert not (tmp_path / "page.csv").exists()


def test_a_row_with_extra_cells_is_refused_not_crashed_on(tmp_path):
    lines = DELIVERY.read_bytes().split(b"\r\n")
    lines[5] += b"\textra"
    bad = tmp_path / "bad.txt"
    bad.write_bytes(b"\r\n".join(lines))
    with pytest.raises(ValueError, match="more cells than the header"):
        convert_file(bad, tmp_path / "bad.csv")
