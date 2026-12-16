"""Shared normalizer: SourceRecord (any site) -> a pipeline.flow_raw row.

This does type conversion and column mapping only. If a value can't be
converted, the reason is collected and the row is rejected; nothing is guessed
or silently set to NULL. Business rules (negative capacity and so on) live in
validate.py.

Mapping choices are documented in the README ("Column mapping").
"""

from __future__ import annotations

import math
import re
from dataclasses import dataclass, field
from datetime import date, datetime
from typing import Any

from . import cycles
from .adapters.base import PipelineConfig
from .records import Direction, FetchRequest, SourceRecord

CAP_TYPE_OPERATIONALLY_AVAILABLE = "Operationally Available"
SOURCE_TYPE_PIPELINE_POSTING = 1  # 0 would be a Criterion Estimate

_DIRECTIONS = {
    "r": Direction.RECEIPT,
    "receipt": Direction.RECEIPT,
    "d": Direction.DELIVERY,
    "delivery": Direction.DELIVERY,
}
# flow_id, flow_short and tsq_sign per direction. tsq_sign: receipts add gas
# to the pipeline, deliveries take it out.
_FLOW = {
    Direction.RECEIPT: (1, "Receipt", 1),
    Direction.DELIVERY: (2, "Delivery", -1),
}


@dataclass
class Normalized:
    row: dict[str, Any] | None
    errors: list[str] = field(default_factory=list)


class _Errors(list):
    def add(self, column: str, value: Any, problem: str) -> None:
        self.append(f"{column}: {problem} (got {value!r})")


def normalize(
    record: SourceRecord,
    request: FetchRequest,
    config: PipelineConfig,
    raw_file: str,
    scraped_at: datetime,
) -> Normalized:
    errors = _Errors()

    gas_day = _to_date(record.gas_day, "eff_gas_day", errors)
    _, start_time = _to_date_and_time(record.effective_start, "eff_gas_day_time", errors)
    end_day, end_time = _to_date_and_time(record.effective_end, "end_eff_gas_day", errors)
    post_day, post_time = _to_date_and_time(record.posted_at, "post_date", errors)

    cycle = cycles.resolve(record.cycle)
    if cycle is None:
        errors.add("cycle_desc", record.cycle, "unknown cycle")

    direction = _DIRECTIONS.get(str(record.direction).strip().lower()) if record.direction else None
    if direction is None:
        errors.add("flow_id", record.direction, "unknown direction")

    loc = _to_text(record.loc)
    tsp = _to_text(record.tsp) or config.tsp

    quantities = {
        column: _to_number(getattr(record, attr), column, errors)
        for column, attr in (
            ("design_capacity", "design_capacity"),
            ("operating_capacity", "operating_capacity"),
            ("scheduled_quantity", "scheduled_quantity"),
            ("operationally_available", "operationally_available"),
            ("unsubscribed_capacity", "unsubscribed_capacity"),
        )
    }

    if errors:
        return Normalized(row=None, errors=list(errors))

    flow_id, flow_short, tsq_sign = _FLOW[direction]
    row: dict[str, Any] = {
        "date_cycle_id": int(f"{gas_day:%Y%m%d}{cycle.cycle_id}") if gas_day else None,
        "nomination_id": _to_text(record.source_row_id),
        "metadata_id": _to_text(record.source_posting_id),
        "tsp": tsp,
        "tsp_short": config.tsp_short,
        "tsp_name": _to_text(record.tsp_name) or config.tsp_name,
        "cycle_id": cycle.cycle_id,
        "hourly_cycle_id": None,
        "cycle_num": cycle.cycle_id,
        "cycle_desc": cycle.name,
        "eff_gas_day": gas_day,
        "eff_gas_day_time": start_time,
        "end_eff_gas_day": end_day,
        "end_eff_gas_day_time": end_time,
        "post_date": post_day,
        "post_time": post_time,
        "cap_type_desc": CAP_TYPE_OPERATIONALLY_AVAILABLE,
        "loc": loc,
        "loc_prop": None,
        "loc_name": _to_text(record.loc_name),
        "loc_segment": _to_text(record.loc_segment),
        "loc_zone": _to_text(record.loc_zone),
        "flow_id": flow_id,
        "flow_short": flow_short,
        "loc_purp_desc": _to_text(record.loc_purpose),
        "loc_qti_id": None,
        "loc_qti_short": _to_text(record.loc_qti),
        "loc_qti": _to_text(record.loc_qti),
        "loc_qti_desc": _to_text(record.loc_qti_desc),
        "meas_basis_desc": _to_text(record.meas_basis),
        "it_id": None,
        "it_num": None,
        "it_desc": _to_text(record.it_indicator),
        **quantities,
        "no_notice_quantity": None,
        "storage_capacity": None,
        "storage_quantity": None,
        "storage_pct_full": None,
        "design_description": None,
        "bidirectional": _to_text(record.bidirectional),
        "source_type_id": SOURCE_TYPE_PIPELINE_POSTING,
        "scrape_date": scraped_at.replace(tzinfo=None),  # column is timestamp (UTC)
        "loc_key": f"{tsp}-{loc}" if loc else None,
        "file_name": raw_file,
        "tsq_sign": tsq_sign,
    }
    return Normalized(row=row)


# ----------------------------------------------------------------- converters
def _to_text(value: Any) -> str | None:
    if value is None:
        return None
    text = str(value).strip()
    return text or None


_NUMBER_RE = re.compile(r"^-?\d+(\.\d+)?$")


def _to_number(value: Any, column: str, errors: _Errors) -> float | None:
    if value is None or (isinstance(value, str) and not value.strip()):
        return None
    if isinstance(value, bool):
        errors.add(column, value, "not a number")
        return None
    if isinstance(value, (int, float)):
        number = float(value)
    elif isinstance(value, str):
        cleaned = value.strip().replace(",", "")
        if not _NUMBER_RE.match(cleaned):
            errors.add(column, value, "not a number")
            return None
        number = float(cleaned)
    else:
        errors.add(column, value, "not a number")
        return None
    if math.isnan(number) or math.isinf(number):
        errors.add(column, value, "not a finite number")
        return None
    return number


_DATE_FORMATS = ("%Y-%m-%d", "%m/%d/%Y")
_DATETIME_FORMATS = (
    "%Y-%m-%dT%H:%M:%S.%f",
    "%Y-%m-%dT%H:%M:%S",
    "%Y-%m-%d %H:%M:%S",
    "%m/%d/%Y %H:%M:%S",
    "%m/%d/%Y %I:%M:%S %p",
    "%m/%d/%Y %I:%M %p",
)


def _parse_datetime(value: Any) -> datetime | None:
    if isinstance(value, datetime):
        return value
    if isinstance(value, date):
        return datetime(value.year, value.month, value.day)
    if not isinstance(value, str):
        return None
    text = value.strip()
    for fmt in _DATETIME_FORMATS + _DATE_FORMATS:
        try:
            return datetime.strptime(text, fmt)
        except ValueError:
            continue
    return None


def _to_date(value: Any, column: str, errors: _Errors) -> date | None:
    if value is None:
        return None
    parsed = _parse_datetime(value)
    if parsed is None:
        errors.add(column, value, "not a date")
        return None
    return parsed.date()


def _to_date_and_time(value: Any, column: str, errors: _Errors) -> tuple[date | None, str | None]:
    if value is None:
        return None, None
    parsed = _parse_datetime(value)
    if parsed is None:
        errors.add(column, value, "not a date/time")
        return None, None
    return parsed.date(), parsed.strftime("%H:%M:%S")
