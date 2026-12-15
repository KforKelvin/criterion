"""Postgres access: schema setup, the idempotent upsert, and the run log."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any, Sequence

import psycopg

from .validate import NATURAL_KEY

SCHEMA_DIR = Path(__file__).resolve().parents[2] / "sql" / "schema"

# Every flow_raw column the loader writes (flow_uuid and load_date are filled
# by the database).
COLUMNS: tuple[str, ...] = (
    "date_cycle_id", "nomination_id", "metadata_id", "tsp", "tsp_short", "tsp_name",
    "cycle_id", "hourly_cycle_id", "cycle_num", "cycle_desc", "eff_gas_day",
    "eff_gas_day_time", "end_eff_gas_day", "end_eff_gas_day_time", "post_date",
    "post_time", "cap_type_desc", "loc", "loc_prop", "loc_name", "loc_segment",
    "loc_zone", "flow_id", "flow_short", "loc_purp_desc", "loc_qti_id",
    "loc_qti_short", "loc_qti", "loc_qti_desc", "meas_basis_desc", "it_id",
    "it_num", "it_desc", "design_capacity", "operating_capacity",
    "scheduled_quantity", "operationally_available", "unsubscribed_capacity",
    "no_notice_quantity", "storage_capacity", "storage_quantity",
    "storage_pct_full", "design_description", "bidirectional", "source_type_id",
    "scrape_date", "loc_key", "file_name", "tsq_sign",
)

# Where a scrape came from and when; these change on every run, so they don't
# count as the row "changing". They are refreshed only when real values change.
PROVENANCE = ("scrape_date", "file_name")

_COMPARED = tuple(c for c in COLUMNS if c not in NATURAL_KEY and c not in PROVENANCE)
_UPDATED = tuple(c for c in COLUMNS if c not in NATURAL_KEY)

UPSERT_SQL = f"""
INSERT INTO pipeline.flow_raw ({", ".join(COLUMNS)})
VALUES ({", ".join(f"%({c})s" for c in COLUMNS)})
ON CONFLICT ({", ".join(NATURAL_KEY)}) DO UPDATE SET
    {", ".join(f"{c} = EXCLUDED.{c}" for c in _UPDATED)},
    load_date = now()
WHERE ({", ".join(f"flow_raw.{c}" for c in _COMPARED)})
      IS DISTINCT FROM
      ({", ".join(f"EXCLUDED.{c}" for c in _COMPARED)})
RETURNING (xmax = 0) AS inserted
"""
# RETURNING yields a row only for inserts and real updates; an unchanged row
# hits the WHERE and returns nothing. xmax = 0 means the row is brand new.


@dataclass
class LoadResult:
    inserted: int = 0
    updated: int = 0
    unchanged: int = 0


def connect() -> psycopg.Connection:
    """Connect using the standard PG* environment variables (from .env)."""
    return psycopg.connect(autocommit=False)


def apply_schema(conn: psycopg.Connection) -> None:
    for path in sorted(SCHEMA_DIR.glob("*.sql")):
        conn.execute(path.read_text())
    conn.commit()


def upsert_rows(conn: psycopg.Connection, rows: Sequence[dict[str, Any]]) -> LoadResult:
    """Upsert inside the caller's transaction."""
    result = LoadResult()
    if not rows:
        return result
    with conn.cursor() as cur:
        cur.executemany(UPSERT_SQL, [{c: row.get(c) for c in COLUMNS} for row in rows], returning=True)
        while True:
            hit = cur.fetchone()
            if hit is not None:
                if hit[0]:
                    result.inserted += 1
                else:
                    result.updated += 1
            if not cur.nextset():
                break
    result.unchanged = len(rows) - result.inserted - result.updated
    return result


def log_unit(
    conn: psycopg.Connection,
    *,
    run_id: str,
    pipeline: str,
    gas_day,
    cycle: str,
    direction: str,
    status: str,
    started_at: datetime,
    fetched: int = 0,
    load: LoadResult | None = None,
    rejected: int = 0,
    flagged: int = 0,
    raw_file: str | None = None,
    error: str | None = None,
) -> None:
    load = load or LoadResult()
    conn.execute(
        """
        INSERT INTO pipeline.run_log (
            run_id, pipeline, gas_day, cycle_desc, direction, status,
            rows_fetched, rows_inserted, rows_updated, rows_unchanged,
            rows_rejected, rows_flagged, raw_file, error, started_at)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """,
        (
            run_id, pipeline, gas_day, cycle, direction, status,
            fetched, load.inserted, load.updated, load.unchanged,
            rejected, flagged, raw_file, error, started_at,
        ),
    )
