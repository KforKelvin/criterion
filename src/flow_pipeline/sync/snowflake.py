"""Snowflake side: connect from .env, create the objects, stage, load, merge."""

from __future__ import annotations

import json
import logging
import os
import warnings
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any

import snowflake.connector

# The connector warns about a future default change, and probes the AWS
# instance metadata address, which only exists on EC2. Neither matters here.
warnings.filterwarnings("ignore", category=FutureWarning, module="snowflake")
logging.getLogger("snowflake").setLevel(logging.ERROR)

from .columns import SYNC_COLUMNS

SETUP_SQL = Path(__file__).resolve().parents[3] / "sql" / "snowflake" / "001_setup.sql"


def connect() -> snowflake.connector.SnowflakeConnection:
    """Connect with the SNOWFLAKE_* settings in .env.

    Key-pair auth when SNOWFLAKE_PRIVATE_KEY_PATH is set, else password.
    SNOWFLAKE_USER is the user's LOGIN_NAME, which can differ from its NAME.
    """
    env = os.environ
    auth: dict[str, Any]
    if env.get("SNOWFLAKE_PRIVATE_KEY_PATH"):
        auth = {"private_key_file": env["SNOWFLAKE_PRIVATE_KEY_PATH"]}
    elif env.get("SNOWFLAKE_PASSWORD"):
        auth = {"password": env["SNOWFLAKE_PASSWORD"]}
    else:
        raise RuntimeError("set SNOWFLAKE_PRIVATE_KEY_PATH or SNOWFLAKE_PASSWORD in .env")
    return snowflake.connector.connect(
        account=env["SNOWFLAKE_ACCOUNT"],
        user=env["SNOWFLAKE_USER"],
        role=env.get("SNOWFLAKE_ROLE") or None,
        warehouse=env.get("SNOWFLAKE_WAREHOUSE") or None,
        login_timeout=60,
        **auth,
    )


def use_target(con, create: bool) -> None:
    """Switch to SNOWFLAKE_DATABASE.SNOWFLAKE_SCHEMA, creating them if asked."""
    db, schema = os.environ["SNOWFLAKE_DATABASE"], os.environ["SNOWFLAKE_SCHEMA"]
    cur = con.cursor()
    if create:
        cur.execute("CREATE DATABASE IF NOT EXISTS IDENTIFIER(%s)", (db,))
        cur.execute("CREATE SCHEMA IF NOT EXISTS IDENTIFIER(%s)", (f"{db}.{schema}",))
    cur.execute("USE SCHEMA IDENTIFIER(%s)", (f"{db}.{schema}",))


def setup(con) -> None:
    """Create or update the stage, tables and merge procedure. Safe to re-run."""
    use_target(con, create=True)
    for cur in con.execute_string(SETUP_SQL.read_text()):
        cur.close()


def watermark(con) -> datetime | None:
    """The newest Postgres load_date already in production.

    Read from FLOW_RAW itself rather than a separate state table: it only moves
    when a merge commits, so a sync that fails anywhere leaves it where it was.
    """
    return con.cursor().execute("SELECT MAX(LOAD_DATE) FROM FLOW_RAW").fetchone()[0]


def staged_row_count(con) -> int:
    return con.cursor().execute("SELECT COUNT(*) FROM FLOW_RAW_STAGING").fetchone()[0]


def put_file(con, path: Path, sync_id: str) -> None:
    con.cursor().execute(
        f"PUT 'file://{path.resolve()}' @FLOW_STAGE/{sync_id}/ AUTO_COMPRESS = FALSE OVERWRITE = TRUE"
    )


@dataclass
class CopyResult:
    files: int
    rows_loaded: int


def copy_into_staging(con, sync_id: str) -> CopyResult:
    """COPY the batch's file into staging, tagging each row with the batch id.

    ON_ERROR = ABORT_STATEMENT: one bad row fails the whole file, so a batch is
    never half-loaded. COPY's load history also refuses to load the same file
    twice, so retrying this step can't double the rows.
    """
    columns = [c.upper() for c in SYNC_COLUMNS]
    select = ", ".join(f"${i}" for i in range(1, len(columns) + 1))
    rows = con.cursor().execute(
        f"""
        COPY INTO FLOW_RAW_STAGING ({", ".join(columns)}, _BATCH_ID, _FILE)
        FROM (SELECT {select}, %s, METADATA$FILENAME FROM @FLOW_STAGE/{sync_id}/)
        FILE_FORMAT = (FORMAT_NAME = FLOW_CSV)
        ON_ERROR = ABORT_STATEMENT
        """,
        (sync_id,),
    ).fetchall()
    # One result row per file: (file, status, rows_parsed, rows_loaded, ...).
    loaded = sum(r[3] for r in rows if len(r) > 3 and isinstance(r[3], int))
    return CopyResult(files=len(rows), rows_loaded=loaded)


def merge(con, sync_id: str) -> dict[str, int]:
    result = con.cursor().execute("CALL MERGE_FLOW_RAW(%s)", (sync_id,)).fetchone()[0]
    return json.loads(result) if isinstance(result, str) else dict(result)


def remove_stage_files(con, sync_id: str) -> None:
    con.cursor().execute(f"REMOVE @FLOW_STAGE/{sync_id}/")
