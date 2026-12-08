"""End-to-end HTTP tests via FastAPI's TestClient: upload, query, failed
rollback, replacement, and query-availability while a replacement runs.
"""
from __future__ import annotations

import threading
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from app import main
from app.storage import Storage

from conftest import full_scan_count, write_bad_parquet, write_daily_parquet

DAY = "2026-12-07"
STATION = "station-A"


@pytest.fixture()
def client(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> TestClient:
    monkeypatch.setattr(main, "storage", Storage(tmp_path / "data"))
    return TestClient(main.app)


@pytest.fixture()
def sample_file(tmp_path: Path) -> Path:
    return write_daily_parquet(tmp_path / "sample.parquet")


def _upload(client: TestClient, path: Path) -> dict:
    with open(path, "rb") as fh:
        return client.post(
            "/api/files",
            data={"station": STATION, "date": DAY},
            files={"file": (path.name, fh, "application/octet-stream")},
        )


def test_health_and_index_page(client: TestClient) -> None:
    assert client.get("/healthz").json() == {"status": "ok"}
    page = client.get("/")
    assert page.status_code == 200
    assert "高温低溶氧" in page.text


def test_upload_list_query_flow(client: TestClient, sample_file: Path) -> None:
    resp = _upload(client, sample_file)
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["num_row_groups"] == 4
    assert body["num_rows"] == 800

    listing = client.get("/api/files").json()["files"]
    assert len(listing) == 1
    assert listing[0]["station"] == STATION and listing[0]["date"] == DAY

    q = client.get(
        "/api/query",
        params={"station": STATION, "date": DAY, "temp_min": 28.0, "do_max": 5.0},
    ).json()
    assert q["index"]["selected_row_groups"] == [3]
    assert q["index"]["selected_count"] == 1
    assert q["index"]["skipped_count"] == 3
    assert q["matched_rows"] == full_scan_count(sample_file, 28.0, 5.0)
    for rec in q["records"]:
        assert rec["water_temp_c"] >= 28.0
        assert rec["dissolved_oxygen_mg_l"] <= 5.0
    # Timestamps are rendered as UTC ISO strings.
    assert q["records"][0]["observed_at"].endswith("+0000")


def test_equality_thresholds_over_http(client: TestClient, sample_file: Path) -> None:
    _upload(client, sample_file)
    q = client.get(
        "/api/query",
        params={"station": STATION, "date": DAY, "temp_min": 28.0, "do_max": 5.0},
    ).json()
    assert any(
        r["water_temp_c"] == 28.0 and r["dissolved_oxygen_mg_l"] == 5.0
        for r in q["records"]
    )


def test_bad_upload_rolls_back_and_old_file_serves(
    client: TestClient, tmp_path: Path, sample_file: Path
) -> None:
    _upload(client, sample_file)
    before = client.get("/api/index", params={"station": STATION, "date": DAY}).json()

    bad = write_bad_parquet(tmp_path / "bad.parquet")
    resp = _upload(client, bad)
    assert resp.status_code == 400
    assert "缺少必需列" in resp.json()["detail"]

    after = client.get("/api/index", params={"station": STATION, "date": DAY}).json()
    assert after == before

    q = client.get(
        "/api/query",
        params={"station": STATION, "date": DAY, "temp_min": 28.0, "do_max": 5.0},
    ).json()
    assert q["index"]["selected_row_groups"] == [3]


def test_replacement_switches_version(client: TestClient, tmp_path: Path, sample_file: Path) -> None:
    _upload(client, sample_file)
    v1 = client.get("/api/files").json()["files"][0]["version"]

    new_file = write_daily_parquet(tmp_path / "v2.parquet", rows_per_group=80, groups=4)
    resp = _upload(client, new_file)
    assert resp.status_code == 200
    assert resp.json()["replaced_previous"] is True

    files = client.get("/api/files").json()["files"]
    assert len(files) == 1 and files[0]["version"] != v1
    idx = client.get("/api/index", params={"station": STATION, "date": DAY}).json()
    assert idx["num_rows"] == 320
    q = client.get(
        "/api/query",
        params={"station": STATION, "date": DAY, "temp_min": 28.0, "do_max": 5.0},
    ).json()
    assert q["version"] == files[0]["version"]
    assert q["matched_rows"] == full_scan_count(new_file, 28.0, 5.0)


def test_unknown_key_returns_404(client: TestClient) -> None:
    resp = client.get(
        "/api/query",
        params={"station": "ghost", "date": DAY, "temp_min": 1, "do_max": 9},
    )
    assert resp.status_code == 404


def test_queries_keep_working_during_replacement(
    client: TestClient, tmp_path: Path, sample_file: Path
) -> None:
    _upload(client, sample_file)
    failures: list[int] = []
    stop = threading.Event()

    def reader() -> None:
        while not stop.is_set():
            r = client.get(
                "/api/query",
                params={"station": STATION, "date": DAY, "temp_min": 28.0, "do_max": 5.0},
            )
            if r.status_code != 200:
                failures.append(r.status_code)

    t = threading.Thread(target=reader)
    t.start()
    try:
        for i in range(4):
            f = write_daily_parquet(tmp_path / f"rep{i}.parquet", rows_per_group=40, groups=4)
            resp = _upload(client, f)
            assert resp.status_code == 200
    finally:
        stop.set()
        t.join()

    assert failures == [], "换档期间查询必须始终命中某一完整版本，不能出现 5xx"
