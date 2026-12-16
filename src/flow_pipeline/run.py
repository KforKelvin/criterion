"""Run the whole pipeline: fetch, save raw, parse, normalize, validate, load.

    uv run flow-pipeline                 # all pipelines, last 3 gas days
    uv run flow-pipeline --days 1 --pipeline bbt_alatenn
    uv run flow-pipeline --gas-day 2026-12-14

Each (pipeline, gas day, cycle, direction) is one unit of work in its own
transaction. A unit that fails is rolled back and logged, and the run carries
on with the next one. The exit code is 1 if any unit failed.
"""

from __future__ import annotations

import argparse
import logging
import os
import sys
import time
import uuid
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import date, datetime, timezone
from pathlib import Path

from dotenv import load_dotenv

from . import gasday, load, storage
from .adapters import Adapter, SourceFormatError
from .normalize import normalize
from .pipelines import PIPELINES, build_adapter
from .records import Direction, FetchRequest
from .validate import natural_key, validate

log = logging.getLogger("flow_pipeline")

DEFAULT_DATA_DIR = Path(__file__).resolve().parents[2] / "data"


@dataclass
class UnitResult:
    status: str  # ok | no_data | failed
    fetched: int = 0
    load: load.LoadResult = field(default_factory=load.LoadResult)
    rejected: int = 0
    flagged: int = 0
    raw_file: str | None = None
    error: str | None = None


@dataclass
class RunContext:
    run_id: str
    run_dir: str
    data_dir: Path
    rejects: storage.IssueWriter
    flags: storage.IssueWriter
    conn: object | None  # psycopg connection, None for --dry-run
    request_delay: float = 0.5


def process_unit(ctx: RunContext, adapter: Adapter, request: FetchRequest) -> UnitResult:
    """Fetch, save, parse, check and load one unit. Raises on failure.

    If anything fails after the raw file is saved, the exception carries the
    file's path (exc.raw_file) so run_log points at the response that broke.
    """
    raw = adapter.fetch(request)
    raw_file = storage.save_raw(ctx.data_dir, ctx.run_dir, raw)  # saved before parsing
    try:
        return _check_and_load(ctx, adapter, request, raw, raw_file)
    except Exception as exc:
        exc.raw_file = raw_file
        raise


def _check_and_load(ctx, adapter, request, raw, raw_file) -> UnitResult:
    records = adapter.parse(raw)
    result = UnitResult(status="ok" if records else "no_data", fetched=len(records), raw_file=raw_file)

    good: list[dict] = []
    seen: set[tuple] = set()
    for record in records:
        norm = normalize(record, request, adapter.config, raw_file, raw.fetched_at)
        reasons = list(norm.errors)
        flags: list[str] = []
        if norm.row is not None:
            verdict = validate(norm.row, request, adapter.config.tsp)
            reasons += verdict.rejects
            flags = verdict.flags
            if not reasons:
                key = natural_key(norm.row)
                if key in seen:
                    reasons.append("duplicate natural key within this response")
                seen.add(key)
        if reasons:
            ctx.rejects.write(
                run_id=ctx.run_id, request=request, raw_file=raw_file,
                loc=record.loc, reasons=reasons, record=vars(record),
            )
            result.rejected += 1
            continue
        if flags:
            ctx.flags.write(
                run_id=ctx.run_id, request=request, raw_file=raw_file,
                loc=record.loc, reasons=flags, record=vars(record),
            )
            result.flagged += 1
        good.append(norm.row)

    if ctx.conn is not None:
        result.load = load.upsert_rows(ctx.conn, good)
    else:
        result.load.inserted = len(good)  # dry run: what would have loaded
    return result


def run(
    pipeline_keys: list[str],
    gas_days: list[date],
    data_dir: Path,
    dry_run: bool = False,
    request_delay: float = 0.5,
) -> int:
    started = datetime.now(timezone.utc)
    run_id = str(uuid.uuid4())
    run_dir = f"{started:%Y%m%dT%H%M%SZ}_{run_id[:8]}"
    file_handler = _setup_file_logging(data_dir / "logs" / f"run_{run_dir}.log")
    try:
        return _run(pipeline_keys, gas_days, data_dir, dry_run, request_delay, started, run_id, run_dir)
    finally:
        logging.getLogger().removeHandler(file_handler)
        file_handler.close()


def _run(pipeline_keys, gas_days, data_dir, dry_run, request_delay, started, run_id, run_dir) -> int:

    log.info(
        "run start run_id=%s pipelines=%s gas_days=%s dry_run=%s",
        run_id, ",".join(pipeline_keys), ",".join(d.isoformat() for d in gas_days), dry_run,
    )

    conn = None
    if not dry_run:
        conn = load.connect()
        load.apply_schema(conn)

    ctx = RunContext(
        run_id=run_id,
        run_dir=run_dir,
        data_dir=data_dir,
        rejects=storage.IssueWriter(data_dir / "rejects" / f"rejects_{run_dir}.csv"),
        flags=storage.IssueWriter(data_dir / "rejects" / f"flags_{run_dir}.csv"),
        conn=conn,
        request_delay=request_delay,
    )
    # (pipeline, cycle) -> totals, for the end-of-run summary
    summary: dict[tuple[str, str], dict[str, int]] = defaultdict(lambda: defaultdict(int))
    failures = 0

    try:
        for key in pipeline_keys:
            adapter = build_adapter(key)
            try:
                cycle_names = adapter.cycles()
            except Exception as exc:  # can't even list cycles: whole pipeline fails
                failures += 1
                log.exception("pipeline failed pipeline=%s error=%s", key, exc)
                _record_pipeline_failure(ctx, key, gas_days, exc)
                continue

            for gas_day_ in gas_days:
                for cycle in cycle_names:
                    for direction in Direction:
                        request = FetchRequest(key, gas_day_, cycle, direction)
                        failures += _run_unit(ctx, adapter, request, summary)
                        time.sleep(ctx.request_delay)  # be polite to the source site
    finally:
        ctx.rejects.close()
        ctx.flags.close()
        if conn is not None:
            conn.close()

    _log_summary(summary)
    log.info(
        "run end run_id=%s failed_units=%d rejects_file=%s flags_file=%s raw_dir=%s",
        run_id, failures, ctx.rejects.path, ctx.flags.path, data_dir / "raw" / run_dir,
    )
    return 1 if failures else 0


def _run_unit(ctx: RunContext, adapter: Adapter, request: FetchRequest, summary) -> int:
    """Run one unit in its own transaction and record it in run_log. Returns 1 on failure."""
    started = datetime.now(timezone.utc)
    unit = f"pipeline={request.pipeline} gas_day={request.gas_day} cycle={request.cycle!r} direction={request.direction.value}"
    try:
        result = process_unit(ctx, adapter, request)
        if ctx.conn is not None:
            _record(ctx, request, started, result)
            ctx.conn.commit()
    except Exception as exc:
        if ctx.conn is not None:
            ctx.conn.rollback()
        kind = "source format changed" if isinstance(exc, SourceFormatError) else type(exc).__name__
        result = UnitResult(status="failed", error=f"{kind}: {exc}", raw_file=getattr(exc, "raw_file", None))
        log.error("unit failed %s error=%s", unit, result.error, exc_info=not isinstance(exc, SourceFormatError))
        if ctx.conn is not None:
            try:
                _record(ctx, request, started, result)
                ctx.conn.commit()
            except Exception:
                ctx.conn.rollback()
                log.exception("could not write run_log for failed unit %s", unit)

    log.info(
        "unit %s status=%s fetched=%d inserted=%d updated=%d unchanged=%d rejected=%d flagged=%d",
        unit, result.status, result.fetched, result.load.inserted, result.load.updated,
        result.load.unchanged, result.rejected, result.flagged,
    )
    totals = summary[(request.pipeline, request.cycle)]
    totals["units"] += 1
    totals[result.status] += 1
    totals["fetched"] += result.fetched
    totals["loaded"] += result.load.inserted + result.load.updated
    totals["unchanged"] += result.load.unchanged
    totals["rejected"] += result.rejected
    totals["flagged"] += result.flagged
    return 1 if result.status == "failed" else 0


def _record_pipeline_failure(ctx: RunContext, key: str, gas_days: list[date], exc: Exception) -> None:
    """One failed run_log row per gas day, so monitoring on run_log sees the outage."""
    if ctx.conn is None:
        return
    kind = "source format changed" if isinstance(exc, SourceFormatError) else type(exc).__name__
    started = datetime.now(timezone.utc)
    try:
        for day in gas_days:
            load.log_unit(
                ctx.conn, run_id=ctx.run_id, pipeline=key, gas_day=day, cycle="(all)",
                direction="(all)", status="failed", started_at=started,
                error=f"could not list cycles: {kind}: {exc}",
            )
        ctx.conn.commit()
    except Exception:
        ctx.conn.rollback()
        log.exception("could not write run_log for failed pipeline %s", key)


def _record(ctx: RunContext, request: FetchRequest, started: datetime, result: UnitResult) -> None:
    load.log_unit(
        ctx.conn,
        run_id=ctx.run_id,
        pipeline=request.pipeline,
        gas_day=request.gas_day,
        cycle=request.cycle,
        direction=request.direction.value,
        status=result.status,
        started_at=started,
        fetched=result.fetched,
        load=result.load,
        rejected=result.rejected,
        flagged=result.flagged,
        raw_file=result.raw_file,
        error=result.error,
    )


def _log_summary(summary) -> None:
    log.info("summary by pipeline and cycle:")
    header = f"{'pipeline':<14} {'cycle':<11} {'units':>5} {'ok':>3} {'empty':>5} {'failed':>6} {'fetched':>7} {'loaded':>6} {'unchanged':>9} {'rejected':>8} {'flagged':>7}"
    log.info(header)
    for (pipeline, cycle), t in sorted(summary.items()):
        log.info(
            f"{pipeline:<14} {cycle:<11} {t['units']:>5} {t['ok']:>3} {t['no_data']:>5} {t['failed']:>6} "
            f"{t['fetched']:>7} {t['loaded']:>6} {t['unchanged']:>9} {t['rejected']:>8} {t['flagged']:>7}"
        )


def _setup_file_logging(path: Path) -> logging.Handler:
    path.parent.mkdir(parents=True, exist_ok=True)
    handler = logging.FileHandler(path, encoding="utf-8")
    handler.setFormatter(logging.Formatter(_LOG_FORMAT))
    logging.getLogger().addHandler(handler)
    return handler


_LOG_FORMAT = "%(asctime)s %(levelname)s %(name)s %(message)s"


def main(argv: list[str] | None = None) -> int:
    load_dotenv()
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--pipeline", action="append", choices=sorted(PIPELINES), help="default: all")
    parser.add_argument("--days", type=int, default=3, help="number of most recent gas days (default 3)")
    parser.add_argument("--gas-day", action="append", type=date.fromisoformat, help="explicit gas day(s), YYYY-MM-DD")
    parser.add_argument("--data-dir", type=Path, default=DEFAULT_DATA_DIR)
    parser.add_argument("--dry-run", action="store_true", help="fetch and validate, but don't touch Postgres")
    parser.add_argument("--request-delay", type=float, default=0.5, help="seconds between requests")
    parser.add_argument("--log-level", default=None)
    args = parser.parse_args(argv)

    logging.basicConfig(
        level=(args.log_level or os.environ.get("LOG_LEVEL") or "INFO").upper(),
        format=_LOG_FORMAT,
        stream=sys.stdout,
    )
    gas_days = sorted(args.gas_day) if args.gas_day else gasday.last_gas_days(args.days)
    return run(
        pipeline_keys=args.pipeline or sorted(PIPELINES),
        gas_days=gas_days,
        data_dir=args.data_dir,
        dry_run=args.dry_run,
        request_delay=args.request_delay,
    )


if __name__ == "__main__":
    sys.exit(main())
