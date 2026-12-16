"""Files on disk: raw responses, the reject file and the flags file."""

from __future__ import annotations

import csv
import json
import os
from datetime import date, datetime
from pathlib import Path
from typing import Any

from .records import RawResponse


def slug(text: str) -> str:
    """File-name form of a cycle name: "Intraday 1" -> "intraday_1".

    Used for raw file names and for finding saved downloads, so both agree.
    """
    return "_".join(text.lower().split())


def raw_path(run_dir: str, raw: RawResponse) -> str:
    """Relative path of a raw file: one per pipeline, gas day, cycle and direction."""
    req = raw.request
    return os.path.join(
        "raw",
        run_dir,
        req.pipeline,
        req.gas_day.isoformat(),
        f"{slug(req.cycle)}_{req.direction.value}.{raw.extension}",
    )


def save_raw(data_dir: Path, run_dir: str, raw: RawResponse) -> str:
    """Write the raw body before anything parses it. Returns the relative path.

    Written to a temp file and renamed, so a crash never leaves a half-written
    file that looks complete.
    """
    relative = raw_path(run_dir, raw)
    target = data_dir / relative
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp = target.with_suffix(target.suffix + ".tmp")
    tmp.write_bytes(raw.body)
    os.replace(tmp, target)
    return relative


class IssueWriter:
    """Append-only CSV for rejected or flagged rows, created with a header up front."""

    FIELDS = ("run_id", "pipeline", "gas_day", "cycle", "direction", "raw_file", "loc", "reasons", "record")

    def __init__(self, path: Path):
        path.parent.mkdir(parents=True, exist_ok=True)
        self.path = path
        self._file = path.open("w", newline="", encoding="utf-8")
        self._writer = csv.DictWriter(self._file, fieldnames=self.FIELDS)
        self._writer.writeheader()
        self._file.flush()
        self.count = 0

    def write(self, *, run_id, request, raw_file, loc, reasons, record) -> None:
        self._writer.writerow(
            {
                "run_id": run_id,
                "pipeline": request.pipeline,
                "gas_day": request.gas_day.isoformat(),
                "cycle": request.cycle,
                "direction": request.direction.value,
                "raw_file": raw_file,
                "loc": loc,
                "reasons": "; ".join(reasons),
                "record": json.dumps(record, default=_json_default, sort_keys=True),
            }
        )
        self._file.flush()
        self.count += 1

    def close(self) -> None:
        self._file.close()


def _json_default(value: Any) -> str:
    if isinstance(value, (date, datetime)):
        return value.isoformat()
    return str(value)
