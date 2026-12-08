"""FastAPI application: upload/replace Parquet daily files and run
joint-index-pruned high-temperature / low-dissolved-oxygen queries.
"""
from __future__ import annotations

import os
import tempfile
from pathlib import Path

from fastapi import FastAPI, File, Form, Request, UploadFile
from fastapi.responses import FileResponse, JSONResponse
from pydantic import BaseModel, Field

from .storage import (
    DO_COL,
    TEMP_COL,
    TIME_COL,
    NotFoundError,
    Storage,
    ValidationError,
    make_key,
)

DATA_ROOT = os.environ.get("APP_DATA_ROOT", str(Path(__file__).resolve().parent.parent / "data"))
STATIC_DIR = Path(__file__).resolve().parent / "static"

app = FastAPI(
    title="河道高温低溶氧监测查询",
    description="按站点和 UTC 日期管理 Parquet 日档，基于行组联合索引筛查高温低溶氧记录。",
    version="1.0.0",
)
storage = Storage(DATA_ROOT)


class Thresholds(BaseModel):
    station: str = Field(..., description="站点标识")
    date: str = Field(..., description="UTC 日期 YYYY-MM-DD")
    temp_min: float = Field(..., description="水温下限（含等于）")
    do_max: float = Field(..., description="溶氧上限（含等于）")


@app.exception_handler(ValidationError)
async def validation_error_handler(request: Request, exc: ValidationError):  # noqa: ARG001
    return JSONResponse(status_code=400, content={"detail": str(exc)})


@app.exception_handler(NotFoundError)
async def not_found_error_handler(request: Request, exc: NotFoundError):  # noqa: ARG001
    return JSONResponse(status_code=404, content={"detail": str(exc)})


@app.get("/", include_in_schema=False)
def index():
    return FileResponse(STATIC_DIR / "index.html")


@app.get("/api/files")
def list_files():
    """所有在档日档及其当前版本。"""
    return {"files": storage.list_keys()}


@app.post("/api/files")
async def upload_file(
    station: str = Form(..., description="站点标识"),
    date: str = Form(..., description="UTC 日期 YYYY-MM-DD"),
    file: UploadFile = File(..., description="Parquet 日档"),
):
    """上传（或整份更正）一个站点某日的 Parquet 日档。

    新档先暂存并完整校验、建好索引，再原子切换；任何一步失败都沿用旧档。
    """
    key = make_key(station, date)
    suffix = ".parquet" if (file.filename or "").lower().endswith(".parquet") else ".bin"
    tmp_fd, tmp_path = tempfile.mkstemp(prefix="upload_", suffix=suffix, dir=storage.staging_dir)
    try:
        with os.fdopen(tmp_fd, "wb") as dst:
            while True:
                chunk = await file.read(1024 * 1024)
                if not chunk:
                    break
                dst.write(chunk)
        result = storage.replace(key, date.strip(), tmp_path)
    finally:
        try:
            os.unlink(tmp_path)
        except FileNotFoundError:
            pass
    return {"status": "ok", **result}


@app.get("/api/query")
def query(station: str, date: str, temp_min: float, do_max: float):
    """一次查询固定使用同一版本的索引和原档（先取版本快照，再筛查）。"""
    key = make_key(station, date)
    # Snapshot first: everything below uses this version's index + Parquet.
    version = storage.current_version(key)
    result = storage.query(version, temp_min=temp_min, do_max=do_max)
    result["columns"] = {
        "time": TIME_COL,
        "water_temp": TEMP_COL,
        "dissolved_oxygen": DO_COL,
    }
    return result


@app.get("/api/index")
def get_index(station: str, date: str):
    """查看当前版本的行组联合索引（便于核对裁剪依据）。"""
    key = make_key(station, date)
    version = storage.current_version(key)
    return storage.load_index(version)


@app.get("/healthz", include_in_schema=False)
def healthz():
    return {"status": "ok"}
