"""Business rules on normalized rows.

Two outcomes besides "fine":
  reject: the row is wrong or unsafe to load. It goes to the reject file with
          every reason, and never reaches the table.
  flag:   the row is odd but is what the pipeline actually posted (for example
          scheduled above operating capacity, which happens on real pipelines).
          It is loaded, counted, and written to the flags file for review.
Rejecting real postings would make the table disagree with the source, which
is worse than loading an odd value with a flag on it.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from .records import Direction, FetchRequest

NATURAL_KEY = ("tsp", "eff_gas_day", "cycle_id", "loc", "flow_id", "cap_type_desc")

QUANTITY_COLUMNS = (
    "design_capacity",
    "operating_capacity",
    "scheduled_quantity",
    "operationally_available",
    "unsubscribed_capacity",
)

# varchar/char limits from the flow_raw DDL. A value that doesn't fit would
# fail the whole insert, so it is rejected per row instead.
COLUMN_LIMITS = {
    "nomination_id": 36,
    "metadata_id": 30,
    "tsp": 15,
    "tsp_short": 3,
    "tsp_name": 100,
    "cycle_desc": 30,
    "eff_gas_day_time": 15,
    "end_eff_gas_day_time": 15,
    "post_time": 25,
    "cap_type_desc": 75,
    "loc": 15,
    "loc_prop": 15,
    "loc_name": 150,
    "loc_segment": 25,
    "loc_zone": 25,
    "flow_short": 25,
    "loc_purp_desc": 50,
    "loc_qti_short": 3,
    "loc_qti": 10,
    "loc_qti_desc": 75,
    "meas_basis_desc": 75,
    "it_desc": 75,
    "design_description": 25,
    "bidirectional": 25,
    "loc_key": 20,
    "file_name": 255,
}

# Quantities are whole dekatherms/MMBtu; allow for float noise only.
TOLERANCE = 0.5

_FLOW_ID = {Direction.RECEIPT: 1, Direction.DELIVERY: 2}


@dataclass
class Verdict:
    rejects: list[str] = field(default_factory=list)
    flags: list[str] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return not self.rejects


def validate(row: dict[str, Any], request: FetchRequest, expected_tsp: str) -> Verdict:
    v = Verdict()

    for column in NATURAL_KEY:
        if row.get(column) in (None, ""):
            v.rejects.append(f"missing key column {column}")
    if row.get("operationally_available") is None:
        v.rejects.append("missing operationally_available")

    for column in QUANTITY_COLUMNS:
        value = row.get(column)
        if value is not None and value < 0:
            v.rejects.append(f"{column} is negative ({value})")

    for column, limit in COLUMN_LIMITS.items():
        value = row.get(column)
        if isinstance(value, str) and len(value) > limit:
            v.rejects.append(f"{column} longer than {limit} characters ({len(value)})")

    # The row must be what we asked for. A mismatch means the site ignored a
    # filter, and loading it would put data under the wrong day, cycle or
    # direction.
    if row.get("tsp") and row["tsp"] != expected_tsp:
        v.rejects.append(f"tsp {row['tsp']} is not the expected {expected_tsp}")
    if row.get("eff_gas_day") and row["eff_gas_day"] != request.gas_day:
        v.rejects.append(f"eff_gas_day {row['eff_gas_day']} is not the requested {request.gas_day}")
    if row.get("cycle_desc") and row["cycle_desc"] != request.cycle:
        v.rejects.append(f"cycle {row['cycle_desc']} is not the requested {request.cycle}")
    if row.get("flow_id") and row["flow_id"] != _FLOW_ID[request.direction]:
        v.rejects.append(f"direction {row['flow_short']} is not the requested {request.direction.value}")

    start, end = row.get("eff_gas_day"), row.get("end_eff_gas_day")
    if start and end and end < start:
        v.rejects.append(f"end_eff_gas_day {end} is before eff_gas_day {start}")

    if v.rejects:
        return v

    # Flags: plausible-but-odd postings, loaded as posted.
    oc, sq, oa = (row.get(c) for c in ("operating_capacity", "scheduled_quantity", "operationally_available"))
    if oc is not None and sq is not None:
        if sq > oc + TOLERANCE:
            v.flags.append(f"scheduled_quantity {sq:g} exceeds operating_capacity {oc:g}")
        if oa is not None:
            expected = oc - sq
            if abs(oa - expected) > TOLERANCE and not (expected < 0 and abs(oa) <= TOLERANCE):
                v.flags.append(
                    f"operationally_available {oa:g} != operating_capacity - scheduled_quantity ({expected:g})"
                )
    design = row.get("design_capacity")
    if design is not None and oc is not None and oc > design + TOLERANCE and design > 0:
        v.flags.append(f"operating_capacity {oc:g} exceeds design_capacity {design:g}")
    return v


def natural_key(row: dict[str, Any]) -> tuple:
    return tuple(row.get(column) for column in NATURAL_KEY)
