"""Column lists shared by the export, the Snowflake COPY and the tests."""

from __future__ import annotations

from ..load import COLUMNS

# Every flow_raw column, in table order. flow_uuid and load_date are filled by
# Postgres, so the loader's COLUMNS leaves them out; the sync carries them.
SYNC_COLUMNS: tuple[str, ...] = ("flow_uuid", *COLUMNS, "load_date")
