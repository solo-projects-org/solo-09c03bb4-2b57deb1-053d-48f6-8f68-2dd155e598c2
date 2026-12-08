"""Storage layer: versioned Parquet daily files + per-row-group min/max index.

Design
------
Each (station, UTC date) pair has one *current version* described by a record
in ``manifest.json``. A version consists of:

* ``data/parquet/<key>/<version>.parquet`` -- the original Parquet daily file
* ``data/index/<key>/<version>.json``      -- row-group level index built from
  the Parquet footer statistics (min/max of water temperature and dissolved
  oxygen per row group)

A replacement upload first lands in a staging area. The new index is built and
the new file is fully validated there; only then are the version files moved
into place and the manifest swapped atomically (temp file + os.replace).
Queries read the manifest once up front and then use *that* version's index and
Parquet file for the whole request, so an index and its data can never be
mixed across versions.
"""
from __future__ import annotations

import json
import os
import re
import threading
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

TIME_COL = "observed_at"
TEMP_COL = "water_temp_c"
DO_COL = "dissolved_oxygen_mg_l"
REQUIRED_COLUMNS = (TIME_COL, TEMP_COL, DO_COL)

_KEY_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.\-]{0,63}$")
_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")


class StorageError(Exception):
    """Base class for storage / validation errors."""


class NotFoundError(StorageError):
    """No current version exists for the requested key."""


class ValidationError(StorageError):
    """An uploaded file failed validation."""


@dataclass(frozen=True)
class VersionRef:
    """Immutable pointer to one consistent (index + data) version."""

    key: str
    version: str
    parquet_path: str
    index_path: str


@dataclass(frozen=True)
class RowGroupStats:
    row_group_id: int
    num_rows: int
    temp_min: float | None
    temp_max: float | None
    do_min: float | None
    do_max: float | None

    def to_dict(self) -> dict[str, Any]:
        return {
            "row_group_id": self.row_group_id,
            "num_rows": self.num_rows,
            "temp_min": self.temp_min,
            "temp_max": self.temp_max,
            "do_min": self.do_min,
            "do_max": self.do_max,
        }

    @classmethod
    def from_dict(cls, d: dict[str, Any]) -> "RowGroupStats":
        return cls(
            row_group_id=int(d["row_group_id"]),
            num_rows=int(d["num_rows"]),
            temp_min=d["temp_min"],
            temp_max=d["temp_max"],
            do_min=d["do_min"],
            do_max=d["do_max"],
        )


def make_key(station: str, date: str) -> str:
    station = station.strip()
    date = date.strip()
    if not _KEY_RE.match(station):
        raise ValidationError(
            "站点名仅允许字母、数字、下划线、点和连字符，且以字母或数字开头（最长 64）"
        )
    if not _DATE_RE.match(date):
        raise ValidationError("UTC 日期格式必须为 YYYY-MM-DD")
    return f"{station}__{date}"


class Storage:
    def __init__(self, root: str | os.PathLike[str]):
        self.root = Path(root).resolve()
        self.parquet_dir = self.root / "parquet"
        self.index_dir = self.root / "index"
        self.staging_dir = self.root / "staging"
        self.manifest_path = self.root / "manifest.json"
        self.parquet_dir.mkdir(parents=True, exist_ok=True)
        self.index_dir.mkdir(parents=True, exist_ok=True)
        self.staging_dir.mkdir(parents=True, exist_ok=True)
        if not self.manifest_path.exists():
            self._write_manifest({})
        # Every replacement performs a read-modify-write of the shared
        # manifest, so all replacements (across keys too) are serialized by
        # one lock. The heavy Parquet validation happens before the swap is
        # committed, keeping the critical section short.
        self._replace_lock = threading.Lock()

    def get_key_lock(self, key: str) -> threading.Lock:
        return self._replace_lock

    # ---------------------------------------------------------------- manifest
    def _read_manifest(self) -> dict[str, dict[str, Any]]:
        try:
            with open(self.manifest_path, "r", encoding="utf-8") as fh:
                data = json.load(fh)
            if not isinstance(data, dict):
                raise StorageError("manifest.json 结构损坏：根节点不是对象")
            return data
        except FileNotFoundError:
            return {}

    def _write_manifest(self, manifest: dict[str, dict[str, Any]]) -> None:
        tmp = self.manifest_path.with_name(".manifest.json.tmp")
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump(manifest, fh, ensure_ascii=False, indent=2, sort_keys=True)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, self.manifest_path)

    def list_keys(self) -> list[dict[str, Any]]:
        manifest = self._read_manifest()
        out = []
        for key, rec in manifest.items():
            station, _, date = key.partition("__")
            out.append(
                {
                    "key": key,
                    "station": station,
                    "date": date,
                    "version": rec["version"],
                    "num_row_groups": rec["num_row_groups"],
                    "num_rows": rec["num_rows"],
                    "replaced_at": rec.get("replaced_at"),
                }
            )
        out.sort(key=lambda x: (x["station"], x["date"]))
        return out

    def current_version(self, key: str) -> VersionRef:
        """Resolve the current version. Snapshot for one whole query."""
        manifest = self._read_manifest()
        rec = manifest.get(key)
        if rec is None:
            raise NotFoundError(f"不存在站点/日期对应的日档：{key}")
        version = rec["version"]
        return VersionRef(
            key=key,
            version=version,
            parquet_path=str(self.parquet_dir / key / f"{version}.parquet"),
            index_path=str(self.index_dir / key / f"{version}.json"),
        )

    # ------------------------------------------------------------------ index
    @staticmethod
    def _stat_value(stat: Any) -> float | None:
        if stat is None:
            return None
        if isinstance(stat, bytes):
            return None
        try:
            value = float(stat)
        except (TypeError, ValueError):
            return None
        # NaN cannot help pruning.
        if value != value:  # pragma: no cover - defensive
            return None
        return value

    def build_index(self, parquet_path: str | os.PathLike[str]) -> dict[str, Any]:
        """Read only the Parquet footer and build row-group min/max stats."""
        try:
            pf = pq.ParquetFile(parquet_path)
        except Exception as exc:  # noqa: BLE001 - surface as validation error
            raise ValidationError(f"无法打开 Parquet 文件：{exc}") from exc

        names = pf.schema_arrow.names
        missing = [c for c in REQUIRED_COLUMNS if c not in names]
        if missing:
            raise ValidationError(f"Parquet 缺少必需列：{', '.join(missing)}")

        idx = {
            col: pf.schema_arrow.names.index(col) for col in REQUIRED_COLUMNS
        }
        groups: list[RowGroupStats] = []
        total_rows = 0
        for rg_id in range(pf.num_row_groups):
            rg = pf.metadata.row_group(rg_id)
            total_rows += rg.num_rows
            temp_col = rg.column(idx[TEMP_COL])
            do_col = rg.column(idx[DO_COL])
            groups.append(
                RowGroupStats(
                    row_group_id=rg_id,
                    num_rows=rg.num_rows,
                    temp_min=self._stat_value(temp_col.statistics.min),
                    temp_max=self._stat_value(temp_col.statistics.max),
                    do_min=self._stat_value(do_col.statistics.min),
                    do_max=self._stat_value(do_col.statistics.max),
                )
            )
        return {
            "schema_version": 1,
            "columns": {
                "time": TIME_COL,
                "water_temp": TEMP_COL,
                "dissolved_oxygen": DO_COL,
            },
            "num_row_groups": pf.num_row_groups,
            "num_rows": total_rows,
            "row_groups": [g.to_dict() for g in groups],
        }

    @staticmethod
    def load_index(version: VersionRef) -> dict[str, Any]:
        with open(version.index_path, "r", encoding="utf-8") as fh:
            return json.load(fh)

    @staticmethod
    def select_row_groups(
        index: dict[str, Any], temp_min: float, do_max: float
    ) -> list[int]:
        """Joint index pruning.

        A row group can hold a qualifying row only when the group's
        temperature range reaches *at least* ``temp_min`` AND its dissolved
        oxygen range reaches *at most* ``do_max``. Equality counts as a match,
        so the comparisons are inclusive. Row groups without usable stats
        (all-null columns) are kept rather than silently skipped.
        """
        selected: list[int] = []
        for g in index["row_groups"]:
            if g["temp_max"] is None or g["temp_min"] is None:
                selected.append(g["row_group_id"])
                continue
            if g["do_max"] is None or g["do_min"] is None:
                selected.append(g["row_group_id"])
                continue
            temp_possible = g["temp_max"] >= temp_min
            do_possible = g["do_min"] <= do_max
            if temp_possible and do_possible:
                selected.append(g["row_group_id"])
        return selected

    # -------------------------------------------------------------- validation
    def validate_parquet(self, path: str | os.PathLike[str], date: str) -> None:
        """Full validation of an uploaded replacement before it becomes live."""
        try:
            pf = pq.ParquetFile(path)
        except Exception as exc:  # noqa: BLE001
            raise ValidationError(f"无法打开 Parquet 文件：{exc}") from exc

        names = pf.schema_arrow.names
        missing = [c for c in REQUIRED_COLUMNS if c not in names]
        if missing:
            raise ValidationError(f"Parquet 缺少必需列：{', '.join(missing)}")

        schema = pf.schema_arrow
        temp_type = schema.field(TEMP_COL).type
        do_type = schema.field(DO_COL).type
        if not pa.types.is_floating(temp_type) and not pa.types.is_integer(temp_type):
            raise ValidationError("水温列必须是数值类型（float/double/int）")
        if not pa.types.is_floating(do_type) and not pa.types.is_integer(do_type):
            raise ValidationError("溶氧列必须是数值类型（float/double/int）")
        time_type = schema.field(TIME_COL).type
        if not (pa.types.is_timestamp(time_type) or pa.types.is_date(time_type)):
            raise ValidationError("观测时刻列必须是 timestamp 或 date 类型")

        if pf.metadata.num_rows == 0:
            raise ValidationError("日档不允许为空（0 行）")

        # Date sanity check from footer statistics only (no data scan needed).
        try:
            time_idx = names.index(TIME_COL)
            mins: list[datetime] = []
            maxs: list[datetime] = []
            for rg_id in range(pf.num_row_groups):
                stats = pf.metadata.row_group(rg_id).column(time_idx).statistics
                lo, hi = stats.min, stats.max
                if lo is None:
                    continue
                if isinstance(lo, datetime):
                    mins.append(lo.astimezone(timezone.utc) if lo.tzinfo else lo.replace(tzinfo=timezone.utc))
                    maxs.append(hi.astimezone(timezone.utc) if hi.tzinfo else hi.replace(tzinfo=timezone.utc))
            if mins:
                day_start = datetime.fromisoformat(date).replace(tzinfo=timezone.utc)
                day_end = datetime.fromisoformat(date).replace(
                    tzinfo=timezone.utc, hour=23, minute=59, second=59, microsecond=999999
                )
                if max(mins) < day_start or min(maxs) > day_end:
                    raise ValidationError(
                        f"观测时刻全部落在 UTC 日期 {date} 之外，请核对日档日期"
                    )
        except ValidationError:
            raise
        except Exception:  # noqa: BLE001 - stats are best-effort, never block on them
            pass

        # Touch every row group once so a corrupt file fails before swap-in.
        try:
            for batch in pf.iter_batches(batch_size=8192, columns=REQUIRED_COLUMNS):
                _ = batch.num_rows
        except Exception as exc:  # noqa: BLE001
            raise ValidationError(f"Parquet 数据无法完整读取：{exc}") from exc

    # ------------------------------------------------------------- replacement
    def replace(
        self, key: str, date: str, src_path: str | os.PathLike[str]
    ) -> dict[str, Any]:
        """Validate stage -> build index -> atomic manifest swap.

        On any failure the previous version stays fully in place and serving.
        """
        lock = self.get_key_lock(key)
        with lock:
            return self._replace_locked(key, date, src_path)

    def _replace_locked(
        self, key: str, date: str, src_path: str | os.PathLike[str]
    ) -> dict[str, Any]:
        old_manifest = self._read_manifest()
        old_rec = old_manifest.get(key)

        stage_dir = self.staging_dir / key
        stage_dir.mkdir(parents=True, exist_ok=True)
        timestamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
        new_version = f"v{timestamp}"
        stage_parquet = stage_dir / f"{new_version}.parquet"
        stage_index = stage_dir / f"{new_version}.json"

        try:
            # 1. Stage the bytes.
            with open(src_path, "rb") as src, open(stage_parquet, "wb") as dst:
                while True:
                    chunk = src.read(1024 * 1024)
                    if not chunk:
                        break
                    dst.write(chunk)
                dst.flush()
                os.fsync(dst.fileno())

            # 2. Validate the whole staged file.
            self.validate_parquet(stage_parquet, date)

            # 3. Build the joint index from the footer.
            index_doc = self.build_index(stage_parquet)
            with open(stage_index, "w", encoding="utf-8") as fh:
                json.dump(index_doc, fh, ensure_ascii=False, indent=2)
                fh.flush()
                os.fsync(fh.fileno())

            # 4. Publish version files (same key dir, unique version names).
            target_parquet_dir = self.parquet_dir / key
            target_index_dir = self.index_dir / key
            target_parquet_dir.mkdir(parents=True, exist_ok=True)
            target_index_dir.mkdir(parents=True, exist_ok=True)
            os.replace(stage_parquet, target_parquet_dir / f"{new_version}.parquet")
            os.replace(stage_index, target_index_dir / f"{new_version}.json")

            # 5. Atomic manifest swap -- the point at which new file + index
            #    become visible together.
            new_manifest = dict(old_manifest)
            new_manifest[key] = {
                "version": new_version,
                "date": date,
                "num_row_groups": index_doc["num_row_groups"],
                "num_rows": index_doc["num_rows"],
                "replaced_at": datetime.now(timezone.utc).isoformat(),
                "previous_version": old_rec["version"] if old_rec else None,
            }
            self._write_manifest(new_manifest)
        except Exception:
            # Roll back staging; published (old) version is untouched.
            for p in (stage_parquet, stage_index):
                try:
                    p.unlink()
                except FileNotFoundError:
                    pass
            raise

        # Superseded version files are deliberately retained: an in-flight
        # query may hold a VersionRef to the old version, and keeping its
        # index + parquet on disk guarantees the snapshot stays readable.
        # A retention/GC policy for old versions is tracked as follow-up work.
        return {
            "key": key,
            "version": new_version,
            "num_row_groups": index_doc["num_row_groups"],
            "num_rows": index_doc["num_rows"],
            "replaced_previous": old_rec is not None,
        }

    # ----------------------------------------------------------------- query
    def query(
        self, version: VersionRef, temp_min: float, do_max: float
    ) -> dict[str, Any]:
        """Run one query against one fixed (index, parquet) version snapshot."""
        index_doc = self.load_index(version)
        selected = self.select_row_groups(index_doc, temp_min, do_max)

        rows: list[dict[str, Any]] = []
        matched_in_file = 0
        if selected:
            import pyarrow.compute as pc

            pf = pq.ParquetFile(version.parquet_path)
            batches = pf.iter_batches(
                batch_size=4096,
                row_groups=selected,
                columns=list(REQUIRED_COLUMNS),
            )
            for batch in batches:
                tbl = pa.Table.from_batches([batch])
                # Inclusive on both thresholds: equality qualifies.
                mask = pc.and_kleene(
                    pc.greater_equal(tbl.column(TEMP_COL), temp_min),
                    pc.less_equal(tbl.column(DO_COL), do_max),
                )
                hit = tbl.filter(mask)
                matched_in_file += hit.num_rows
                rows.extend(_table_to_records(hit))

        skipped = index_doc["num_row_groups"] - len(selected)
        return {
            "key": version.key,
            "version": version.version,
            "thresholds": {"water_temp_min": temp_min, "dissolved_oxygen_max": do_max},
            "index": {
                "num_row_groups": index_doc["num_row_groups"],
                "selected_row_groups": selected,
                "selected_count": len(selected),
                "skipped_count": skipped,
                "row_groups": index_doc["row_groups"],
            },
            "matched_rows": matched_in_file,
            "records": rows,
        }


# pyarrow.compute is imported inside query() to keep module import light.


def _table_to_records(tbl: pa.Table) -> list[dict[str, Any]]:
    """Convert a small result table to JSON-friendly dicts; UTC ISO timestamps."""
    import pyarrow.compute as pc

    n = tbl.num_rows
    if n == 0:
        return []
    time_arr = tbl.column(TIME_COL)
    if pa.types.is_date(time_arr.type):
        time_arr = pc.cast(time_arr, pa.timestamp("us", tz="UTC"))
    elif pa.types.is_timestamp(time_arr.type) and time_arr.type.tz is None:
        time_arr = pc.assume_timezone(time_arr, "UTC")
    else:
        time_arr = pc.cast(time_arr, pa.timestamp("us", tz="UTC"))
    time_str = pc.strftime(time_arr, format="%Y-%m-%dT%H:%M:%S%z")

    temp_vals = tbl.column(TEMP_COL).to_pylist()
    do_vals = tbl.column(DO_COL).to_pylist()
    time_vals = time_str.to_pylist()
    return [
        {
            TIME_COL: time_vals[i],
            TEMP_COL: temp_vals[i],
            DO_COL: do_vals[i],
        }
        for i in range(n)
    ]
