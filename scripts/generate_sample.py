"""Generate sample Parquet daily files for the river monitoring demo.

Each file contains several row groups with deliberately different
temperature / dissolved-oxygen ranges, so joint index pruning is visible:

* a cool + high-oxygen group   (pruned by either threshold)
* a hot  + high-oxygen group   (pruned only by the DO side of the joint index)
* a cool + low-oxygen group    (pruned only by the temperature side)
* a hot  + low-oxygen group    (kept; contains the qualifying records)

Run:  python scripts/generate_sample.py [output_dir]
"""
from __future__ import annotations

import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

ROWS_PER_GROUP = 500

# (label, temp low, temp high, do low, do high)
GROUP_PROFILES = [
    ("cool_high_do", 18.0, 22.0, 8.0, 10.0),
    ("hot_high_do", 28.0, 32.0, 7.0, 9.0),
    ("cool_low_do", 20.0, 24.0, 3.0, 5.0),
    ("hot_low_do", 27.0, 33.0, 2.0, 6.0),
]

SCHEMA = pa.schema(
    [
        pa.field("observed_at", pa.timestamp("us", tz="UTC")),
        pa.field("water_temp_c", pa.float64()),
        pa.field("dissolved_oxygen_mg_l", pa.float64()),
    ]
)


def build_table(day: str, profile_index: int, rng: np.random.Generator) -> pa.Table:
    _, t_lo, t_hi, do_lo, do_hi = GROUP_PROFILES[profile_index]
    base = datetime.fromisoformat(day).replace(tzinfo=timezone.utc)
    # Spread observations across the UTC day.
    offsets = np.sort(rng.integers(0, 24 * 3600, size=ROWS_PER_GROUP))
    times = np.array(
        [base + timedelta(seconds=int(s)) for s in offsets], dtype=object
    )
    temps = rng.uniform(t_lo, t_hi, ROWS_PER_GROUP).round(2)
    do = rng.uniform(do_lo, do_hi, ROWS_PER_GROUP).round(2)

    # Pin a few rows exactly on the demo thresholds (28.0C / 5.0 mg/L)
    # so the inclusive ("equals qualifies") rule is observable.
    if profile_index == 3:
        temps[0] = 28.0
        do[0] = 5.0
        temps[1] = 28.0
        do[1] = 4.2
        temps[2] = 29.6
        do[2] = 5.0

    return pa.table(
        {
            "observed_at": pa.array(times, type=pa.timestamp("us", tz="UTC")),
            "water_temp_c": pa.array(temps, type=pa.float64()),
            "dissolved_oxygen_mg_l": pa.array(do, type=pa.float64()),
        },
        schema=SCHEMA,
    )


def write_daily_file(out_dir: Path, station: str, day: str, seed: int) -> Path:
    rng = np.random.default_rng(seed)
    out_path = out_dir / f"{station}__{day}.parquet"
    writer = pq.ParquetWriter(out_path, SCHEMA, compression="snappy")
    try:
        for gi in range(len(GROUP_PROFILES)):
            writer.write_table(build_table(day, gi, rng))
    finally:
        writer.close()
    return out_path


def main() -> None:
    out_dir = Path(sys.argv[1]) if len(sys.argv) > 1 else Path("sample")
    out_dir.mkdir(parents=True, exist_ok=True)

    plan = [
        ("station-A", "2026-12-06", 101),
        ("station-A", "2026-12-07", 202),
        ("station-B", "2026-12-07", 303),
    ]
    for station, day, seed in plan:
        path = write_daily_file(out_dir, station, day, seed)
        pf = pq.ParquetFile(path)
        print(
            f"{path.name}: {pf.num_row_groups} row groups, {pf.metadata.num_rows} rows"
        )
    print("Sample files written to", out_dir.resolve())


if __name__ == "__main__":
    main()
