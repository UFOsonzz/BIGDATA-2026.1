#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p data/catalog artifacts results
if [[ ! -f .env ]]; then
  umask 077
  python3 - <<'PY' > .env
import secrets
print('MINIO_ROOT_USER=finstream')
for key in ['MINIO_ROOT_PASSWORD','CLICKHOUSE_PASSWORD','GRAFANA_PASSWORD']:
    print(key+'='+secrets.token_hex(16))
PY
fi
docker compose config --quiet
