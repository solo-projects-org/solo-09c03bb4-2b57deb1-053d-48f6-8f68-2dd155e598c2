# 河道高温低溶氧实测记录查询系统

按 **站点 + UTC 日期** 管理 Parquet 日档，用 FastAPI + PyArrow 实现高温（水温 ≥ 下限）、
低溶氧（溶氧 ≤ 上限，等于阈值也算达标）实测记录筛查。行组级**联合索引**在查询时跳过
所有不可能命中的行组，页面展示达标记录与实际读取的行组数。日档支持整份更正，更正期间
旧档照常服务，成功后新档与新索引以同一版本原子生效，失败沿用旧档；每次查询固定使用同一
版本的索引和原档。

## 目录结构

```
app/
  main.py            FastAPI 路由（上传/更正、查询、索引查看）
  storage.py         存储层：版本管理、行组联合索引、原子换档、查询
  static/index.html  单页前端（无外部 CDN 依赖）
scripts/
  generate_sample.py 生成样例 Parquet（4 个温/氧区间不同的行组）
  seed_sample.py     将样例写入数据目录（容器首启自动执行）
tests/
  test_storage.py    存储层自测（裁剪正确性、含等于、换档原子性、快照一致性）
  test_api.py        HTTP 端到端自测（上传、查询、失败回滚、换档期间可查）
docker/Dockerfile, docker-compose.yml, docker/entrypoint.sh
```

## 数据约定

Parquet 日档必须包含三列（可含其他列）：

| 列名 | 含义 | 类型 |
| --- | --- | --- |
| `observed_at` | 观测时刻（UTC） | timestamp / date |
| `water_temp_c` | 水温（°C） | 数值 |
| `dissolved_oxygen_mg_l` | 溶氧（mg/L） | 数值 |

## 启动（Docker Compose）

```bash
docker compose up --build
# 浏览器打开 http://localhost:8000
```

首次启动会把 `sample/` 中的三个样例日档写入数据卷并建立索引；之后重启不会重复播种。

本地无 Docker 时：

```bash
pip install -r requirements.txt
python scripts/generate_sample.py sample
python scripts/seed_sample.py --data-root ./data --sample-dir ./sample
uvicorn app.main:app --host 0.0.0.0 --port 8000
```

## 试查步骤（样例）

1. 左侧选择 `station-A · 2026-12-07`（4 个行组，每组 500 行）。
2. 水温下限填 `28`，溶氧上限填 `5`，点击「执行筛查」。
3. 联合索引只放行同时满足「行组最高水温 ≥ 28」且「行组最低溶氧 ≤ 5」的行组：
   - 凉/高氧、热/高氧、凉/低氧三个行组被跳过；
   - 仅热/低氧行组被实际读取，页面显示读取 1 个、跳过 3 个行组及达标记录；
   - 含恰好等于 28.0°C / 5.0 mg/L 的边界记录，验证含等于规则。
4. 上传同名日档做整份更正：成功后列表出现新版本；上传一个坏文件会报错且查询仍命中旧档。

## API 摘要

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/api/files` | 在档日档与当前版本列表 |
| POST | `/api/files` | multipart 上传/整份更正（station, date, file） |
| GET | `/api/query?station=&date=&temp_min=&do_max=` | 联合索引裁剪查询 |
| GET | `/api/index?station=&date=` | 查看当前版本行组索引 |
| GET | `/healthz` | 健康检查 |

## 自测

```bash
python -m pytest tests/ -q
```
