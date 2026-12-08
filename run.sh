#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
./scripts/bootstrap.sh
uv sync --frozen
if [[ "${1:-}" == "suite" ]]; then shift; fi
if [[ $# == 0 ]]; then set -- --config configs/smoke.yaml; fi
if [[ "${1:-}" == "--config" ]]; then
  uv run finstream prepare
  if ! docker image inspect finstream-minio:local >/dev/null 2>&1; then docker compose build minio; fi
  docker compose build jobmanager
  docker compose up -d --no-build kafka minio clickhouse jobmanager taskmanager
  uv run finstream suite "$@"
else
  uv run finstream "$@"
fi
