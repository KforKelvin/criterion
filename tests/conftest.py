"""Shared fixtures.

Parsing/normalizing/validation tests use real responses saved from the site
(tests/fixtures/quorum), so they don't depend on the live site.

Database tests (marked `db`) run against a separate `criterion_test` database
in the docker-compose Postgres, created on demand. They are skipped if
Postgres isn't reachable.
"""

from __future__ import annotations

import copy
import json
import os
from datetime import date, datetime, timezone
from pathlib import Path

import pytest
from dotenv import load_dotenv

from flow_pipeline.adapters import PipelineConfig
from flow_pipeline.records import Direction, FetchRequest, RawResponse

FIXTURES = Path(__file__).parent / "fixtures" / "quorum"
TEST_DB = "criterion_test"

load_dotenv(Path(__file__).resolve().parents[1] / ".env")

CONFIG = PipelineConfig(
    key="bbt_alatenn",
    adapter="quorum",
    tsp="006900773",
    tsp_short="ATN",
    tsp_name="BBT (AlaTenn), LLC",
    options={"base_url": "https://example.invalid/BBTPA1IPWS", "tspno": 3},
)
GAS_DAY = date(2026, 12, 14)
SCRAPED_AT = datetime(2026, 12, 15, 21, 53, 44, tzinfo=timezone.utc)


def fixture_bytes(name: str) -> bytes:
    return (FIXTURES / name).read_bytes()


def fixture_pages(name: str) -> list[dict]:
    return json.loads(fixture_bytes(name))


def request_for(direction: Direction, cycle: str = "Timely", gas_day: date = GAS_DAY) -> FetchRequest:
    return FetchRequest("bbt_alatenn", gas_day, cycle, direction)


def raw_for(body: bytes, request: FetchRequest) -> RawResponse:
    return RawResponse(request=request, body=body, extension="json", fetched_at=SCRAPED_AT, url="https://example.invalid")


def mutate_rows(name: str, edits: dict[int, dict]) -> bytes:
    """A real fixture with some rows edited, for bad-data tests. Keeps Total consistent."""
    pages = copy.deepcopy(fixture_pages(name))
    rows = pages[0]["Data"]
    for index, changes in edits.items():
        rows[index].update(changes)
    return json.dumps(pages).encode()


# ---------------------------------------------------------------- database
def _admin_conninfo() -> dict:
    return {
        "host": os.environ.get("PGHOST", "localhost"),
        "port": os.environ.get("PGPORT", "5432"),
        "user": os.environ.get("PGUSER", "criterion"),
        "password": os.environ.get("PGPASSWORD"),
        "dbname": os.environ.get("PGDATABASE", "criterion"),
        "connect_timeout": 3,
    }


@pytest.fixture(scope="session")
def test_database():
    """Create criterion_test if needed, apply the schema, point PG* at it."""
    psycopg = pytest.importorskip("psycopg")
    try:
        admin = psycopg.connect(**_admin_conninfo(), autocommit=True)
    except psycopg.OperationalError as exc:
        pytest.skip(f"Postgres not reachable ({exc}); run `make up`")
    with admin:
        exists = admin.execute("SELECT 1 FROM pg_database WHERE datname = %s", (TEST_DB,)).fetchone()
        if not exists:
            admin.execute(f'CREATE DATABASE "{TEST_DB}"')

    previous = os.environ.get("PGDATABASE")
    os.environ["PGDATABASE"] = TEST_DB
    from flow_pipeline import load

    with load.connect() as conn:
        load.apply_schema(conn)
    yield TEST_DB
    if previous is None:
        os.environ.pop("PGDATABASE", None)
    else:
        os.environ["PGDATABASE"] = previous


@pytest.fixture
def db(test_database):
    """A connection to an empty criterion_test."""
    from flow_pipeline import load

    with load.connect() as conn:
        conn.execute("TRUNCATE pipeline.flow_raw, pipeline.run_log")
        conn.commit()
        yield conn
