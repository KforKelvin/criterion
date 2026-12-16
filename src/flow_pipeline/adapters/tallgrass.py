"""Adapter for Tallgrass Interstate Gas Transmission (TIGT), from saved downloads.

Live access is blocked: every request to pipeline.tallgrassenergylp.com,
including from an embedded browser, gets an Incapsula bot-protection page. We
don't work around bot protection. Instead, a person saves the Point Capacity
page's Download output in their own browser (one file per gas day, cycle and
direction), and this adapter reads those files in place of the website:

    <source_dir>/<YYYY-MM-DD>_<cycle>_<direction>.txt
    e.g. 2026-12-12_intraday_1_receipt.txt

Everything after fetch() (raw copy, normalizing, validation, loading, logging)
is the shared pipeline, unchanged. If Tallgrass grants an approved way in, only
fetch() changes: parse() already reads exactly what the Download button returns.

The download is tab-separated text with Windows line endings. Things that
differ from what the column names suggest:
  - Scheduled quantity is NET_SCHD_QTY. SCHD_QTY is mostly 0; only
    OP_CAP_QTY - NET_SCHD_QTY = OPER_AVAIL_CAP_QTY holds on every row.
  - The file has no direction column. Direction is the radio button chosen on
    the page, so it comes from the request (and the file name).
"""

from __future__ import annotations

import csv
import io
from datetime import datetime, timezone
from pathlib import Path

from .. import cycles
from ..storage import slug
from ..records import Direction, FetchRequest, RawResponse, SourceRecord
from .base import Adapter, SourceFormatError

REQUIRED_COLUMNS = frozenset(
    {
        "TSP_DUNS_NO",
        "TSP_NM",
        "GAS_DAY",
        "CYCLE_NAME",
        "LOC_ID",
        "LOC_NM",
        "BI_DI",
        "LOC_GRP_ID",
        "CAP_QTY",
        "UNSUB_QTY",
        "NET_SCHD_QTY",
        "OP_CAP_QTY",
        "OPER_AVAIL_CAP_QTY",
        "IT_IND",
        "POST_DT",
        "POST_TM",
    }
)

_DIRECTION_CODE = {Direction.RECEIPT: "R", Direction.DELIVERY: "D"}
_LOC_QTI = {Direction.RECEIPT: "RPQ", Direction.DELIVERY: "DPQ"}


class SourceFileMissing(Exception):
    """No saved download for this gas day, cycle and direction."""


class TallgrassFileAdapter(Adapter):
    def __init__(self, config, session=None):
        super().__init__(config, session)
        self.source_dir = Path(config.options["source_dir"])

    def cycles(self) -> list[str]:
        return [c.name for c in cycles.CYCLES]

    def path_for(self, request: FetchRequest) -> Path:
        return self.source_dir / f"{request.gas_day.isoformat()}_{slug(request.cycle)}_{request.direction.value}.txt"

    def fetch(self, request: FetchRequest) -> RawResponse:
        path = self.path_for(request)
        if not path.is_file():
            raise SourceFileMissing(
                f"no saved download at {path}; live access to Tallgrass is blocked, "
                "so this gas day, cycle and direction must be saved from the site first"
            )
        return RawResponse(
            request=request,
            body=path.read_bytes(),
            extension="txt",
            fetched_at=datetime.now(timezone.utc),
            url=path.resolve().as_uri(),
        )

    def parse(self, raw: RawResponse) -> list[SourceRecord]:
        direction = raw.request.direction
        return [_to_record(row, direction) for row in read_rows(raw.body)]


def read_rows(body: bytes) -> list[dict[str, str]]:
    """Read a Point Capacity download into dicts. Raise on a shape change."""
    try:
        text = body.decode("utf-8-sig")
    except UnicodeDecodeError as exc:
        raise SourceFormatError(f"download is not text: {exc}") from exc
    reader = csv.DictReader(io.StringIO(text, newline=""), delimiter="\t")
    header = set(reader.fieldnames or [])
    missing = REQUIRED_COLUMNS - header
    if missing:
        raise SourceFormatError(f"download is missing columns {sorted(missing)}")
    rows = list(reader)
    for line_no, row in enumerate(rows, start=2):
        # DictReader puts surplus cells under the key None. Don't drop them:
        # they mean the columns no longer line up (e.g. a tab inside a comment).
        if None in row:
            raise SourceFormatError(f"line {line_no} has more cells than the header")
    return rows


def _to_record(row: dict[str, str], direction: Direction) -> SourceRecord:
    return SourceRecord(
        gas_day=row["GAS_DAY"],
        cycle=row["CYCLE_NAME"],
        direction=_DIRECTION_CODE[direction],
        loc=row["LOC_ID"],
        tsp=row["TSP_DUNS_NO"],
        tsp_name=row["TSP_NM"],
        loc_name=row["LOC_NM"],
        loc_segment=row["LOC_GRP_ID"],
        bidirectional=row["BI_DI"],
        loc_qti=_LOC_QTI[direction],
        it_indicator=row["IT_IND"],
        posted_at=f"{row['POST_DT']} {row['POST_TM']}",
        design_capacity=row["CAP_QTY"],
        operating_capacity=row["OP_CAP_QTY"],
        scheduled_quantity=row["NET_SCHD_QTY"],
        operationally_available=row["OPER_AVAIL_CAP_QTY"],
        unsubscribed_capacity=row["UNSUB_QTY"],
        extra={
            "gross_scheduled_qty": row.get("SCHD_QTY"),
            "drn": row.get("DRN_NO"),
            "all_qty_available": row.get("AVAIL_QTY_IND"),
            "qty_reason": row.get("QTY_REASON"),
            "comments": row.get("COMMENTS"),
        },
    )
