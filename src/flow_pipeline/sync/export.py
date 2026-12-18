"""Postgres side: export the rows that are new or changed since a watermark."""

from __future__ import annotations

import gzip
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path

import psycopg
from psycopg import sql

from .columns import SYNC_COLUMNS


@dataclass
class Export:
    path: Path
    rows: int
    since: datetime | None  # lower bound used (watermark minus overlap), None = everything
    max_load_date: datetime | None


def export_changes(
    conn: psycopg.Connection,
    watermark: datetime | None,
    overlap: timedelta,
    path: Path,
) -> Export:
    """Write rows with load_date > watermark - overlap to a gzipped CSV.

    load_date is set to now() (the transaction's start time) when a row is
    inserted or really changes. A loader transaction that started before the
    last export but committed after it would carry a load_date just below the
    watermark, so the export reaches back `overlap` to pick those up. Rows sent
    twice are harmless: the merge leaves unchanged rows alone.

    The count and the COPY read one REPEATABLE READ snapshot, so they agree.
    """
    since = watermark - overlap if watermark is not None else None
    where = sql.SQL("WHERE load_date > {}").format(sql.Literal(since)) if since else sql.SQL("")
    query = sql.SQL("SELECT {cols} FROM pipeline.flow_raw {where} ORDER BY load_date").format(
        cols=sql.SQL(", ").join(sql.Identifier(c) for c in SYNC_COLUMNS), where=where
    )
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".part")
    conn.rollback()
    conn.isolation_level = psycopg.IsolationLevel.REPEATABLE_READ
    try:
        with conn.cursor() as cur:
            cur.execute(sql.SQL("SELECT count(*), max(load_date) FROM ({}) q").format(query))
            rows, max_load_date = cur.fetchone()
            with gzip.open(tmp, "wb") as out, cur.copy(
                sql.SQL("COPY ({}) TO STDOUT WITH (FORMAT csv, HEADER true)").format(query)
            ) as copy:
                for chunk in copy:
                    out.write(chunk)
        conn.commit()
    finally:
        conn.isolation_level = None
    tmp.replace(path)
    return Export(path=path, rows=rows, since=since, max_load_date=max_load_date)
