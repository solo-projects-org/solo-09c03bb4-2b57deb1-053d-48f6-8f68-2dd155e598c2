"""Seed sample Parquet daily files into a Storage root.

Used by the Docker entrypoint on first boot, and usable locally:
    python scripts/seed_sample.py --data-root ./data --sample-dir ./sample
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from app.storage import Storage  # noqa: E402


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--data-root", required=True)
    parser.add_argument("--sample-dir", required=True)
    args = parser.parse_args()

    storage = Storage(args.data_root)
    sample_dir = Path(args.sample_dir)
    files = sorted(sample_dir.glob("*.parquet"))
    if not files:
        print(f"[seed] no parquet files in {sample_dir}")
        return
    for path in files:
        station, date = path.stem.split("__", 1)
        key = f"{station}__{date}"
        result = storage.replace(key, date, path)
        print(
            f"[seed] {path.name} -> {result['version']} "
            f"({result['num_row_groups']} row groups, {result['num_rows']} rows)"
        )


if __name__ == "__main__":
    main()
