"""The contract between site adapters and the shared normalizer.

An adapter's only job is to turn a site's response into SourceRecords. It does
no type conversion and no business rules: values stay as the site sent them
(strings, numbers, None), so the normalizer and validator see exactly what the
site said and can reject it with a precise reason.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date, datetime
from enum import Enum
from typing import Any


class Direction(str, Enum):
    RECEIPT = "receipt"
    DELIVERY = "delivery"


@dataclass(frozen=True)
class FetchRequest:
    """One unit of work: a pipeline, gas day, cycle and direction."""

    pipeline: str
    gas_day: date
    cycle: str  # canonical cycle name, see cycles.py
    direction: Direction


@dataclass(frozen=True)
class RawResponse:
    """Exactly what came back from the site, saved to disk before parsing."""

    request: FetchRequest
    body: bytes
    extension: str  # "json" or "html"; used for the raw file name
    fetched_at: datetime
    url: str


@dataclass
class SourceRecord:
    """One posted row, in site-neutral field names but with site values.

    Fields an adapter can't fill stay None. `extra` holds anything else the
    site published, which the normalizer may map to optional columns.
    """

    # Keys
    gas_day: Any
    cycle: Any  # site's cycle text, e.g. "Intraday 1"
    direction: Any  # site's direction code or text, e.g. "R" / "Receipt"
    loc: Any
    # Pipeline identity as the site reports it (checked against config)
    tsp: Any = None
    tsp_name: Any = None
    # Descriptive
    loc_name: Any = None
    loc_zone: Any = None
    loc_segment: Any = None
    bidirectional: Any = None
    loc_purpose: Any = None
    loc_qti: Any = None
    loc_qti_desc: Any = None
    meas_basis: Any = None
    it_indicator: Any = None
    effective_start: Any = None
    effective_end: Any = None
    posted_at: Any = None
    source_row_id: Any = None
    source_posting_id: Any = None
    # Quantities
    design_capacity: Any = None
    operating_capacity: Any = None
    scheduled_quantity: Any = None
    operationally_available: Any = None
    unsubscribed_capacity: Any = None
    extra: dict[str, Any] = field(default_factory=dict)
