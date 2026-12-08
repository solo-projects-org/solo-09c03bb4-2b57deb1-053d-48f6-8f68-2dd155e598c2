"""Storage layer tests: joint pruning, inclusive thresholds, atomic
replacement with rollback, and version-snapshot consistency.
"""
from __future__ import annotations

import json
import threading
from pathlib import Path

import pyarrow.parquet as pq
import pytest

from app.storage import (
    DO_COL,
    TEMP_COL,
    Storage,
    ValidationError,
    make_key,
)

from conftest import full_scan_count, write_bad_parquet, write_daily_parquet

DAY = "2026-12-07"
KEY = make_key("station-A", DAY)


@pytest.fixture()
def storage(tmp_path: Path) -> Storage:
    return Storage(tmp_path / "data")


@pytest.fixture()
def daily_file(tmp_path: Path) -> Path:
    return write_daily_parquet(tmp_path / "daily.parquet")


def test_replace_publishes_index_and_version(storage: Storage, daily_file: Path) -> None:
    result = storage.replace(KEY, DAY, daily_file)
    assert result["num_row_groups"] == 4
    assert result["num_rows"] == 800
    assert result["replaced_previous"] is False

    version = storage.current_version(KEY)
    assert Path(version.parquet_path).exists()
    assert Path(version.index_path).exists()
    index = storage.load_index(version)
    assert [g["row_group_id"] for g in index["row_groups"]] == [0, 1, 2, 3]
    # Stats come from the real Parquet footer.
    g0 = index["row_groups"][0]
    assert g0["temp_min"] == pytest.approx(18.0, abs=0.01)
    assert g0["do_max"] == pytest.approx(10.0, abs=0.01)


def test_joint_pruning_skips_three_of_four_groups(storage: Storage, daily_file: Path) -> None:
    storage.replace(KEY, DAY, daily_file)
    version = storage.current_version(KEY)
    result = storage.query(version, temp_min=28.0, do_max=5.0)

    assert result["index"]["selected_row_groups"] == [3]
    assert result["index"]["selected_count"] == 1
    assert result["index"]["skipped_count"] == 3
    # Row groups 1 (hot but high DO) and 2 (low DO but cool) prove the index
    # is joint: either single-column pruner alone would have kept one of them.
    assert result["matched_rows"] == full_scan_count(daily_file, 28.0, 5.0)
    for rec in result["records"]:
        assert rec[TEMP_COL] >= 28.0
        assert rec[DO_COL] <= 5.0


def test_threshold_equality_qualifies(storage: Storage, daily_file: Path) -> None:
    storage.replace(KEY, DAY, daily_file)
    version = storage.current_version(KEY)
    result = storage.query(version, temp_min=28.0, do_max=5.0)

    boundary = [
        r for r in result["records"]
        if r[TEMP_COL] == 28.0 and r[DO_COL] == 5.0
    ]
    assert boundary, "恰好等于双阈值的行必须达标"
    # Tighten by epsilon: the exact-boundary rows must now drop out.
    tighter = storage.query(version, temp_min=28.0001, do_max=4.9999)
    assert all(not (r[TEMP_COL] == 28.0 and r[DO_COL] == 5.0) for r in tighter["records"])


def test_no_row_group_selected_means_zero_io(storage: Storage, daily_file: Path) -> None:
    storage.replace(KEY, DAY, daily_file)
    version = storage.current_version(KEY)
    result = storage.query(version, temp_min=99.0, do_max=0.0)
    assert result["index"]["selected_count"] == 0
    assert result["index"]["skipped_count"] == 4
    assert result["matched_rows"] == 0
    assert result["records"] == []


def test_failed_replacement_keeps_old_version(storage: Storage, tmp_path: Path, daily_file: Path) -> None:
    storage.replace(KEY, DAY, daily_file)
    old_version = storage.current_version(KEY)
    old_index = storage.load_index(old_version)

    bad = write_bad_parquet(tmp_path / "bad.parquet")
    with pytest.raises(ValidationError):
        storage.replace(KEY, DAY, bad)

    current = storage.current_version(KEY)
    assert current.version == old_version.version
    assert storage.load_index(current) == old_index
    # The old file still serves correct data.
    result = storage.query(current, temp_min=28.0, do_max=5.0)
    assert result["index"]["selected_row_groups"] == [3]

    # Non-parquet garbage must fail the same way.
    garbage = tmp_path / "garbage.parquet"
    garbage.write_bytes(b"not a parquet file at all")
    with pytest.raises(ValidationError):
        storage.replace(KEY, DAY, garbage)
    assert storage.current_version(KEY).version == old_version.version

    # Staging area must be cleaned after failure.
    assert not list((storage.staging_dir / KEY).glob("*"))


def test_successful_replacement_switches_both_atomically(storage: Storage, tmp_path: Path, daily_file: Path) -> None:
    storage.replace(KEY, DAY, daily_file)
    v1 = storage.current_version(KEY)

    # Replacement file with only two row groups (100 rows each).
    new_file = write_daily_parquet(
        tmp_path / "v2.parquet", rows_per_group=100, groups=2
    )
    result = storage.replace(KEY, DAY, new_file)
    assert result["replaced_previous"] is True
    v2 = storage.current_version(KEY)
    assert v2.version != v1.version
    index2 = storage.load_index(v2)
    assert index2["num_row_groups"] == 2
    assert index2["num_rows"] == 200

    # Old version files remain on disk for snapshot readers (GC is follow-up).
    assert Path(v1.parquet_path).exists()
    assert Path(v1.index_path).exists()

    # New version answers queries; manifest never points at a missing file.
    out = storage.query(v2, temp_min=28.0, do_max=5.0)
    assert out["version"] == v2.version


def test_query_snapshot_remains_consistent_during_replacement(
    storage: Storage, tmp_path: Path, daily_file: Path
) -> None:
    storage.replace(KEY, DAY, daily_file)
    snapshot = storage.current_version(KEY)

    errors: list[Exception] = []
    rows_seen: list[int] = []

    def reader() -> None:
        try:
            for _ in range(30):
                out = storage.query(snapshot, temp_min=28.0, do_max=5.0)
                # Every response must come from the pinned version.
                assert out["version"] == snapshot.version
                rows_seen.append(out["matched_rows"])
        except Exception as exc:  # noqa: BLE001 - report from thread
            errors.append(exc)

    t = threading.Thread(target=reader)
    t.start()

    for i in range(5):
        f = write_daily_parquet(tmp_path / f"rep{i}.parquet", rows_per_group=50, groups=4)
        storage.replace(KEY, DAY, f)
    t.join()

    assert not errors
    assert rows_seen, "reader should have executed queries"
    assert len(set(rows_seen)) == 1, "同一版本快照的查询结果必须稳定"
    assert storage.current_version(KEY).version != snapshot.version


def test_manifest_is_valid_json_at_every_stage(storage: Storage, tmp_path: Path, daily_file: Path) -> None:
    storage.replace(KEY, DAY, daily_file)
    json.loads(storage.manifest_path.read_text(encoding="utf-8"))
    bad = write_bad_parquet(tmp_path / "bad.parquet")
    with pytest.raises(ValidationError):
        storage.replace(KEY, DAY, bad)
    manifest = json.loads(storage.manifest_path.read_text(encoding="utf-8"))
    assert KEY in manifest and manifest[KEY]["version"] == storage.current_version(KEY).version


def test_invalid_key_inputs(storage: Storage, tmp_path: Path) -> None:
    f = write_daily_parquet(tmp_path / "x.parquet")
    with pytest.raises(ValidationError):
        storage.replace(make_key("bad station", DAY), DAY, f)
    with pytest.raises(ValidationError):
        make_key("station-A", "2026/12/07")


def test_concurrent_replaces_across_keys_lose_no_manifest_entries(
    storage: Storage, tmp_path: Path
) -> None:
    stations = [f"station-{i}" for i in range(8)]
    errors: list[Exception] = []

    def worker(station: str) -> None:
        try:
            for round_no in range(3):
                f = write_daily_parquet(
                    tmp_path / f"{station}-{round_no}.parquet",
                    rows_per_group=20,
                    groups=4,
                )
                key = make_key(station, DAY)
                storage.replace(key, DAY, f)
        except Exception as exc:  # noqa: BLE001 - report from thread
            errors.append(exc)

    threads = [threading.Thread(target=worker, args=(s,)) for s in stations]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert not errors
    keys = {f["key"] for f in storage.list_keys()}
    assert keys == {make_key(s, DAY) for s in stations}


def test_footer_stats_match_file_metadata(storage: Storage, daily_file: Path) -> None:
    storage.replace(KEY, DAY, daily_file)
    version = storage.current_version(KEY)
    index = storage.load_index(version)
    pf = pq.ParquetFile(version.parquet_path)
    names = pf.schema_arrow.names
    t_idx, d_idx = names.index(TEMP_COL), names.index(DO_COL)
    for rg_id, g in enumerate(index["row_groups"]):
        meta = pf.metadata.row_group(rg_id)
        assert g["temp_min"] == pytest.approx(meta.column(t_idx).statistics.min)
        assert g["temp_max"] == pytest.approx(meta.column(t_idx).statistics.max)
        assert g["do_min"] == pytest.approx(meta.column(d_idx).statistics.min)
        assert g["do_max"] == pytest.approx(meta.column(d_idx).statistics.max)
