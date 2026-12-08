#!/usr/bin/env bash
# Seed sample daily files into an empty data volume, then exec the main command.
set -euo pipefail

if [ ! -f "${APP_DATA_ROOT}/manifest.json" ]; then
  echo "[entrypoint] data volume empty, seeding sample Parquet files..."
  python scripts/seed_sample.py --data-root "${APP_DATA_ROOT}" --sample-dir sample
else
  echo "[entrypoint] existing data found at ${APP_DATA_ROOT}, skip seeding"
fi

exec "$@"
