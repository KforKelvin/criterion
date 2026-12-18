"""flow-reconcile: compare Postgres and Snowflake, per pipeline and gas day.

For each (tsp, eff_gas_day) it compares the row count and the totals of the
four quantity columns, and reports every group that differs or exists on one
side only. It also checks that Snowflake has no duplicate natural keys and
that staging is empty. Exit code 1 if anything is off.
"""

from __future__ import annotations

import argparse
import logging
import math
import sys
from dataclasses import dataclass
from datetime import date
from typing import Iterable

from dotenv import load_dotenv

from .. import load
from ..pipelines import PROJECT_DIR
from . import snowflake as sf

MEASURES = ("rows", "design_capacity", "operating_capacity", "scheduled_quantity", "operationally_available")

_AGG = """
SELECT tsp, eff_gas_day, count(*),
       sum(design_capacity), sum(operating_capacity),
       sum(scheduled_quantity), sum(operationally_available)
FROM {table}
GROUP BY tsp, eff_gas_day
"""

Key = tuple[str, date]


@dataclass
class Difference:
    tsp: str
    gas_day: date
    measure: str
    postgres: float | None
    snowflake: float | None


def _by_key(rows: Iterable[tuple]) -> dict[Key, tuple]:
    return {(r[0], r[1]): tuple(r[2:]) for r in rows}


def _same(a, b) -> bool:
    if a is None or b is None:
        return a is None and b is None
    # Float totals can differ in the last bits depending on summing order.
    return math.isclose(float(a), float(b), rel_tol=1e-9, abs_tol=1e-6)


def compare(pg_rows: Iterable[tuple], sf_rows: Iterable[tuple]) -> list[Difference]:
    pg, snow = _by_key(pg_rows), _by_key(sf_rows)
    diffs: list[Difference] = []
    for key in sorted(pg.keys() | snow.keys(), key=lambda k: (k[0] or "", k[1] or date.min)):
        a, b = pg.get(key), snow.get(key)
        if a is None or b is None:
            diffs.append(Difference(*key, "missing in " + ("postgres" if a is None else "snowflake"),
                                    a[0] if a else None, b[0] if b else None))
            continue
        for measure, x, y in zip(MEASURES, a, b):
            if not _same(x, y):
                diffs.append(Difference(*key, measure, x, y))
    return diffs


def main(argv: list[str] | None = None) -> int:
    load_dotenv(PROJECT_DIR / ".env")
    argparse.ArgumentParser(description=__doc__).parse_args(argv)

    pg = load.connect()
    try:
        pg_rows = pg.execute(_AGG.format(table="pipeline.flow_raw")).fetchall()
    finally:
        pg.close()
    con = sf.connect()
    try:
        sf.use_target(con, create=False)
        cur = con.cursor()
        sf_rows = cur.execute(_AGG.format(table="FLOW_RAW")).fetchall()
        dup_keys = cur.execute(
            "SELECT COUNT(*) FROM (SELECT 1 FROM FLOW_RAW GROUP BY TSP, EFF_GAS_DAY, CYCLE_ID, LOC,"
            " FLOW_ID, CAP_TYPE_DESC HAVING COUNT(*) > 1)"
        ).fetchone()[0]
        staged = sf.staged_row_count(con)
    finally:
        con.close()

    pg_map, sf_map = _by_key(pg_rows), _by_key(sf_rows)
    print(f"{'tsp':<11} {'gas_day':<11} {'pg_rows':>8} {'sf_rows':>8} {'pg_sched':>14} {'sf_sched':>14}  status")
    diffs = compare(pg_rows, sf_rows)
    bad = {(d.tsp, d.gas_day) for d in diffs}
    for key in sorted(pg_map.keys() | sf_map.keys(), key=lambda k: (k[0] or "", k[1] or date.min)):
        a, b = pg_map.get(key, (None,) * 5), sf_map.get(key, (None,) * 5)
        print(f"{key[0]!s:<11} {key[1]!s:<11} {a[0]!s:>8} {b[0]!s:>8} {a[3]!s:>14} {b[3]!s:>14}  "
              f"{'DIFF' if key in bad else 'ok'}")
    for d in diffs:
        print(f"DIFF {d.tsp} {d.gas_day} {d.measure}: postgres={d.postgres} snowflake={d.snowflake}")
    print(f"total rows: postgres={sum(r[0] for r in pg_map.values())} snowflake={sum(r[0] for r in sf_map.values())}")
    print(f"snowflake duplicate natural keys: {dup_keys}")
    print(f"rows waiting in staging: {staged}")

    ok = not diffs and dup_keys == 0 and staged == 0
    print("RECONCILED" if ok else "NOT RECONCILED")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
