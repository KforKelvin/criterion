"""Adapter for Quorum-hosted informational postings (myquorumcloud.com).

The Operationally Available page is a Kendo grid. The HTML has no data in it;
the grid loads rows from a JSON endpoint:

    POST {base_url}/OpAvailPosting/GetOpAvailPostings?tspno={tspno}
    form: GasDay=MM/DD/YYYY, CycleId=<site cycle code>,
          filter=FlowIndCode~eq~'R'|'D', page=N, pageSize=N

so this adapter calls that endpoint directly instead of parsing HTML. Site
cycle codes come from the page's own code table (Quorum uses 6 for Intraday 3),
and are mapped to canonical cycles by name.

Any Quorum-hosted pipeline can reuse this adapter with a different base_url
and tspno in its PipelineConfig.
"""

from __future__ import annotations

import json
import logging
from datetime import datetime, timezone

from .. import cycles
from ..records import Direction, FetchRequest, RawResponse, SourceRecord
from .base import Adapter, SourceFormatError

log = logging.getLogger(__name__)

CYCLE_CODE_TABLE_ID = 52008
PAGE_SIZE = 1000
MAX_PAGES = 50  # guard against a site that keeps reporting more rows

_DIRECTION_CODE = {Direction.RECEIPT: "R", Direction.DELIVERY: "D"}

# Keys every row must carry. A missing key (not a null value) means the site
# changed shape, so the whole response is refused rather than half-loaded.
REQUIRED_ROW_KEYS = frozenset(
    {
        "TspDunsNo",
        "TspNm",
        "GasDay",
        "CycleDescr",
        "FlowIndCode",
        "LocId",
        "LocNm",
        "EffDate",
        "EffDateTo",
        "PostDate",
        "DesignCapQty",
        "OprCapQty",
        "TotalSchdQty",
        "OprAvailCapQty",
    }
)


class QuorumAdapter(Adapter):
    def __init__(self, config, session=None):
        super().__init__(config, session)
        self.base_url = config.options["base_url"].rstrip("/")
        self.tspno = config.options["tspno"]
        self._site_cycle_codes: dict[str, int] | None = None

    # ------------------------------------------------------------------ cycles
    def cycles(self) -> list[str]:
        return [name for name, _ in sorted(self._cycle_codes().items(), key=_cycle_order)]

    def _cycle_codes(self) -> dict[str, int]:
        """Canonical cycle name -> the site's cycle code, read from the site."""
        if self._site_cycle_codes is None:
            url = f"{self.base_url}/OpAvailPosting/GetCodeTable"
            resp = self.session.get(
                url, params={"codeTableId": CYCLE_CODE_TABLE_ID}, timeout=(10, 60)
            )
            resp.raise_for_status()
            self._site_cycle_codes = parse_cycle_code_table(resp.content)
        return self._site_cycle_codes

    # ------------------------------------------------------------------- fetch
    def fetch(self, request: FetchRequest) -> RawResponse:
        url = f"{self.base_url}/OpAvailPosting/GetOpAvailPostings"
        form = {
            "GasDay": request.gas_day.strftime("%m/%d/%Y"),
            "CycleId": str(self._cycle_codes()[request.cycle]),
            "filter": f"FlowIndCode~eq~'{_DIRECTION_CODE[request.direction]}'",
            "sort": "",
            "group": "",
            "pageSize": str(PAGE_SIZE),
        }
        fetched_at = datetime.now(timezone.utc)
        pages: list[bytes] = []
        seen = 0
        for page in range(1, MAX_PAGES + 1):
            resp = self.session.post(
                url,
                params={"tspno": self.tspno},
                data={**form, "page": str(page)},
                headers={"X-Requested-With": "XMLHttpRequest"},
                timeout=(10, 60),
            )
            resp.raise_for_status()
            if "json" not in resp.headers.get("Content-Type", ""):
                raise SourceFormatError(
                    f"expected JSON from {url}, got {resp.headers.get('Content-Type')!r}: "
                    f"{resp.text[:200]!r}"
                )
            pages.append(resp.content)
            body = resp.json()
            seen += len(body.get("Data") or [])
            if not body.get("Data") or seen >= (body.get("Total") or 0):
                break
        else:
            raise SourceFormatError(f"more than {MAX_PAGES} pages; refusing to continue")

        # The raw file is the list of page bodies, byte for byte. Usually one page.
        raw = b"[" + b",".join(pages) + b"]"
        return RawResponse(
            request=request,
            body=raw,
            extension="json",
            fetched_at=fetched_at,
            url=f"{url}?tspno={self.tspno}",
        )

    # ------------------------------------------------------------------- parse
    def parse(self, raw: RawResponse) -> list[SourceRecord]:
        return parse_postings(raw.body)


def parse_cycle_code_table(body: bytes) -> dict[str, int]:
    """Parse the site's cycle list into {canonical name: site code}.

    A cycle we can't map is logged and skipped, so a new or renamed cycle shows
    up as a warning instead of crashing the run.
    """
    try:
        entries = json.loads(body)
    except ValueError as exc:
        raise SourceFormatError(f"cycle code table is not JSON: {exc}") from exc
    if not isinstance(entries, list) or not entries:
        raise SourceFormatError("cycle code table is empty or not a list")

    codes: dict[str, int] = {}
    for entry in entries:
        try:
            site_code = int(entry["Q_CODE_"])
            site_name = entry["Q_DECODE_"]
        except (KeyError, TypeError, ValueError) as exc:
            raise SourceFormatError(f"unexpected cycle code table entry {entry!r}") from exc
        canonical = cycles.resolve(site_name)
        if canonical is None:
            log.warning("unknown site cycle; skipping site_code=%s site_name=%r", site_code, site_name)
            continue
        codes[canonical.name] = site_code
    if not codes:
        raise SourceFormatError("no known cycles in the cycle code table")
    return codes


def parse_postings(body: bytes) -> list[SourceRecord]:
    try:
        pages = json.loads(body)
    except ValueError as exc:
        raise SourceFormatError(f"response is not JSON: {exc}") from exc
    if not isinstance(pages, list):
        raise SourceFormatError("raw body should be a list of page responses")

    records: list[SourceRecord] = []
    expected_total = None
    for page in pages:
        if not isinstance(page, dict) or "Data" not in page or "Total" not in page:
            raise SourceFormatError("page is missing the Data/Total envelope")
        if page.get("Errors"):
            raise SourceFormatError(f"site returned errors: {page['Errors']!r}")
        expected_total = page["Total"]
        for row in page["Data"] or []:
            missing = REQUIRED_ROW_KEYS - row.keys()
            if missing:
                raise SourceFormatError(f"row is missing keys {sorted(missing)}")
            records.append(_to_record(row))

    if expected_total is not None and len(records) != expected_total:
        raise SourceFormatError(
            f"site reported Total={expected_total} but returned {len(records)} rows"
        )
    return records


def _to_record(row: dict) -> SourceRecord:
    return SourceRecord(
        gas_day=row["GasDay"],
        cycle=row["CycleDescr"],
        direction=row["FlowIndCode"],
        loc=row["LocId"],
        tsp=row["TspDunsNo"],
        tsp_name=row["TspNm"],
        loc_name=row["LocNm"],
        loc_zone=row.get("ZoneNm"),
        loc_purpose=row.get("LocPurpDescr"),
        loc_qti=row.get("LocQtyTypeCode"),
        loc_qti_desc=row.get("LocQtyTypeDescr"),
        meas_basis=row.get("MeasBasisDescr"),
        it_indicator=row.get("ItIndDescr"),
        effective_start=row["EffDate"],
        effective_end=row["EffDateTo"],
        posted_at=row["PostDate"],
        # Not ObjectID: it looks like a row id, but the site issues new ones for
        # the same rows from day to day, so it would make every re-run a change.
        source_row_id=None,
        source_posting_id=row.get("OpAvailPostingHdrId"),
        design_capacity=row["DesignCapQty"],
        operating_capacity=row["OprCapQty"],
        scheduled_quantity=row["TotalSchdQty"],
        operationally_available=row["OprAvailCapQty"],
        extra={"all_qty_available": row.get("AllQtyIndDescr"), "qty_reason": row.get("QtyReason")},
    )


def _cycle_order(item: tuple[str, int]) -> int:
    canonical = cycles.resolve(item[0])
    return canonical.cycle_id if canonical else 99
