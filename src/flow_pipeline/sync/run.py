"""flow-sync: move new and changed flow_raw rows from Postgres to Snowflake.

Steps, each safe to repeat:
  1. read the watermark: MAX(LOAD_DATE) in Snowflake's FLOW_RAW
  2. export Postgres rows with load_date past it to data/sync/<sync_id>/
  3. PUT the file to the internal stage, COPY it into FLOW_RAW_STAGING
  4. CALL MERGE_FLOW_RAW(): dedupe staging, update changed rows, insert new
     ones, clear the merged batches, all in one transaction
  5. remove the staged file

The watermark only moves when step 4 commits. If any step fails, the next run
exports from the same point again, and anything already in staging is merged
with it (deduplicated), so nothing is lost or doubled.
"""

from __future__ import annotations

import argparse
import logging
import sys
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

from dotenv import load_dotenv

from .. import load
from ..pipelines import PROJECT_DIR
from . import snowflake as sf
from .export import export_changes

log = logging.getLogger("flow_pipeline.sync")

STEPS = ("export", "put", "copy")


class StoppedForTest(Exception):
    """Raised by --stop-after to simulate a crash partway through."""


def sync(data_dir: Path, overlap: timedelta, full: bool, stop_after: str | None) -> dict:
    sync_id = f"{datetime.now(timezone.utc):%Y%m%dT%H%M%SZ}_{uuid.uuid4().hex[:8]}"
    log.info("sync start sync_id=%s", sync_id)

    con = sf.connect()
    try:
        sf.setup(con)
        mark = None if full else sf.watermark(con)
        leftover = sf.staged_row_count(con)
        log.info("watermark=%s overlap=%s staged_leftover_rows=%d", mark, overlap, leftover)

        pg = load.connect()
        try:
            exp = export_changes(pg, mark, overlap, data_dir / "sync" / sync_id / "flow_raw.csv.gz")
        finally:
            pg.close()
        log.info("export rows=%d since=%s max_load_date=%s file=%s", exp.rows, exp.since, exp.max_load_date, exp.path)
        _maybe_stop("export", stop_after)

        if exp.rows:
            sf.put_file(con, exp.path, sync_id)
            log.info("put @FLOW_STAGE/%s/", sync_id)
            _maybe_stop("put", stop_after)

            copied = sf.copy_into_staging(con, sync_id)
            log.info("copy files=%d rows_loaded=%d", copied.files, copied.rows_loaded)
            if copied.rows_loaded != exp.rows:
                raise RuntimeError(f"COPY loaded {copied.rows_loaded} rows but the export has {exp.rows}")
            _maybe_stop("copy", stop_after)

        if exp.rows or leftover:
            counts = sf.merge(con, sync_id)
            batches = counts.pop("batches", None) or []
            log.info("merge %s batches=%d", " ".join(f"{k}={v}" for k, v in counts.items()), len(batches))
            # Files of every merged batch, including ones a crashed run left.
            for batch in batches:
                sf.remove_stage_files(con, batch)
        else:
            counts = {"staged": 0, "deduped": 0, "inserted": 0, "updated": 0, "unchanged": 0}
            log.info("nothing to sync")
        log.info("sync end sync_id=%s new_watermark=%s", sync_id, sf.watermark(con))
        return counts
    finally:
        con.close()


def _maybe_stop(step: str, stop_after: str | None) -> None:
    if stop_after == step:
        raise StoppedForTest(f"stopped after {step} (--stop-after)")


def main(argv: list[str] | None = None) -> int:
    load_dotenv(PROJECT_DIR / ".env")
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--data-dir", type=Path, default=PROJECT_DIR / "data")
    parser.add_argument("--overlap-minutes", type=int, default=15,
                        help="re-export this far behind the watermark (default 15)")
    parser.add_argument("--full", action="store_true", help="ignore the watermark and export every row")
    parser.add_argument("--stop-after", choices=STEPS,
                        help="testing only: stop after this step, as if the sync crashed")
    parser.add_argument("--log-level", default="INFO")
    args = parser.parse_args(argv)
    logging.basicConfig(level=args.log_level, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    try:
        sync(args.data_dir, timedelta(minutes=args.overlap_minutes), args.full, args.stop_after)
    except StoppedForTest as exc:
        log.warning("%s; run again to finish", exc)
        return 2
    except Exception:
        log.exception("sync failed; nothing past the last committed merge changed. Run again to retry")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
