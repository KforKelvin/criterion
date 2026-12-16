"""Convert Tallgrass Point Capacity downloads (tab-separated .txt) to CSV.

The site's Download button returns tab-separated text with Windows line
endings. The pipeline itself reads those .txt files directly (they are the raw
source and stay untouched), so this conversion is not part of a run. It exists
so the saved downloads can be opened in a spreadsheet or handed to tools that
expect CSV:

    uv run flow-tallgrass-csv tallgrass_samples/raw tallgrass_samples/csv

Each output has exactly the same cells as its input; values with commas (the
pipeline name, for example) are quoted, not split.
"""

from __future__ import annotations

import argparse
import csv
import sys
from pathlib import Path

from ..adapters.base import SourceFormatError
from ..adapters.tallgrass import read_rows


def convert_file(txt_path: Path, csv_path: Path) -> Path:
    """Convert one download. Refuses anything that isn't a Point Capacity file."""
    try:
        rows = read_rows(Path(txt_path).read_bytes())  # same checks the adapter uses
    except SourceFormatError as exc:
        raise ValueError(f"{txt_path} is not a Tallgrass Point Capacity download: {exc}") from exc
    if not rows:
        raise ValueError(f"{txt_path} has a header but no rows")

    csv_path = Path(csv_path)
    csv_path.parent.mkdir(parents=True, exist_ok=True)
    tmp = csv_path.with_suffix(csv_path.suffix + ".tmp")
    with tmp.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)
    tmp.replace(csv_path)
    return csv_path


def convert_dir(src_dir: Path, dst_dir: Path) -> list[Path]:
    """Convert every .txt in src_dir to a .csv of the same name in dst_dir."""
    return [convert_file(txt, Path(dst_dir) / f"{txt.stem}.csv") for txt in sorted(Path(src_dir).glob("*.txt"))]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("src_dir", type=Path, help="folder of saved .txt downloads")
    parser.add_argument("dst_dir", type=Path, help="folder to write .csv files to")
    args = parser.parse_args(argv)
    written = convert_dir(args.src_dir, args.dst_dir)
    print(f"converted {len(written)} file(s) to {args.dst_dir}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
