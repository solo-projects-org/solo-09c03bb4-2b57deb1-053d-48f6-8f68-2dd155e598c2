"""Shared test helpers: build in-memory Parquet daily files with distinct
row-group temperature / DO ranges, mirroring the sample data layout.
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

SCHEMA = pa.schema(
    [
        pa.field("observed_at", pa.timestamp("us", tz="UTC")),
        pa.field("water_temp_c", pa.float64()),
        pa.field("dissolved_oxygen_mg_l", pa.float64()),
    ]
)

# (temp low, temp high, do low, do high)
PROFILES = [
    (18.0, 22.0, 8.0, 10.0),   # 0 cool / high DO
    (28.0, 32.0, 7.0, 9.0),    # 1 hot / high DO
    (20.0, 24.0, 3.0, 5.0),    # 2 cool / low DO
    (27.0, 33.0, 2.0, 6.0),    # 3 hot / low DO (only survivor at 28 / 5)
]


def _group_table(day: str, gi: int, rows: int, pin_boundary: bool) -> pa.Table:
    t_lo, t_hi, do_lo, do_hi = PROFILES[gi]
    base = datetime.fromisoformat(day).replace(tzinfo=timezone.utc)
    temps, dos, times = [], [], []
    for i in range(rows):
        # Deterministic spread inside the profile range.
        frac = (i * 37 % rows) / max(rows - 1, 1)
        temps.append(round(t_lo + frac * (t_hi - t_lo), 2))
        dos.append(round(do_lo + ((i * 53) % rows) / max(rows - 1, 1) * (do_hi - do_lo), 2))
        times.append(base + timedelta(seconds=i * 60))
    if pin_boundary and gi == 3:
        temps[0], dos[0] = 28.0, 5.0      # exactly on both thresholds
        temps[1], dos[1] = 28.0, 4.4      # temp on lower bound
        temps[2], dos[2] = 30.1, 5.0      # DO on upper bound
    return pa.table(
        {
            "observed_at": pa.array(times, type=pa.timestamp("us", tz="UTC")),
            "water_temp_c": pa.array(temps, type=pa.float64()),
            "dissolved_oxygen_mg_l": pa.array(dos, type=pa.float64()),
        },
        schema=SCHEMA,
    )


def write_daily_parquet(
    path: Path,
    day: str = "2026-12-07",
    rows_per_group: int = 200,
    groups: int = 4,
    pin_boundary: bool = True,
) -> Path:
    writer = pq.ParquetWriter(path, SCHEMA, compression="snappy")
    try:
        for gi in range(groups):
            writer.write_table(_group_table(day, gi, rows_per_group, pin_boundary))
    finally:
        writer.close()
    return path


def write_bad_parquet(path: Path) -> Path:
    """A Parquet file missing the required DO column."""
    tbl = pa.table(
        {
            "observed_at": pa.array(
                [datetime(2026, 12, 7, tzinfo=timezone.utc)],
                type=pa.timestamp("us", tz="UTC"),
            ),
            "water_temp_c": pa.array([25.0], type=pa.float64()),
        }
    )
    pq.write_table(tbl, path)
    return path


def full_scan_count(path: Path, temp_min: float, do_max: float) -> int:
    """Reference implementation: read the whole file and filter in Python."""
    tbl = pq.read_table(path)
    count = 0
    temps = tbl.column("water_temp_c").to_pylist()
    dos = tbl.column("dissolved_oxygen_mg_l").to_pylist()
    for t, d in zip(temps, dos):
        if t >= temp_min and d <= do_max:
            count += 1
    return count
