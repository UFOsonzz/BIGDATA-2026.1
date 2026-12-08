# FinStream

GDELT global analytics + BTC/ETH/SOL market research with Kafka, Apache Flink, ClickHouse, Iceberg/MinIO, DuckDB and Grafana.

The dataset is **already downloaded** under `data/`: **24.558 GB uncompressed** (22.872 GiB), **2025-06-01 to 2025-06-12 exclusive, UTC**. All **3,201** archives are checksum/CRC validated. This size is raw GDELT + Binance expansion; Parquet, Kafka, checkpoints and experiment outputs consume additional disk. Raw data and credentials are excluded from source archives.

## Start here

Requirements: Linux, Docker Engine + Compose, and [uv](https://docs.astral.sh/uv/). For the local profile, allow approximately 8 GB free RAM and 60 GB additional free disk beyond the raw dataset. A server with 32–64 GB RAM is more practical for full-data experiments. Services bind to localhost by default.

```bash
# Existing downloaded data: normalize (resumable), start stack, run light golden + matrix.
./run.sh --config configs/light.yaml --resume

# Browser/API and monitoring, after the benchmark stack is running.
docker compose --profile ui --profile monitor up -d --build api grafana prometheus
```

Open [FinStream](http://localhost:8000), [Flink](http://localhost:8081), [Grafana](http://localhost:3000), [Prometheus](http://localhost:9090), [MinIO console](http://localhost:9001). Grafana user: `admin`; credentials are generated in the ignored, permission-restricted `.env`. The ClickHouse user is `finstream`. Do not include `.env` in a submission.

MinIO's historical registry images were unavailable during implementation. `deploy/minio/Dockerfile` builds official MinIO source at the pinned `RELEASE.2025-09-07T16-13-09Z` tag (commit `07c3a429bfed`). This first build takes longer than pulling an image. The local build may reuse the same source compiled on the host; runtime artifacts record the binary hash. The Flink Kafka connector is pinned to `3.3.0-1.20` and Flink to `1.20.3`.

## Commands

```bash
./run.sh audit                         # sizes, manifest hash, complete consecutive UTC coverage
./run.sh prepare                       # bounded-memory typed Parquet + DLQ; skips completed files
./run.sh research                      # full dataset OHLCV, causal features, purged M0–M3 experiments
./run.sh lake-load                     # promote immutable ZIP + Silver Parquet to MinIO/Iceberg
./run.sh live --once                   # optional current GDELT poll; separate from historical benchmark
./run.sh suite --config configs/light.yaml --resume
./run.sh suite --config configs/server.yaml --resume
./run.sh cleanup RUN_ID                # only that run's Kafka + ClickHouse resources
uv run pytest -q

# Fresh acquisition on another machine, only if data were not copied:
./run.sh download --target-gb 24 --start 2025-06-01 --workers 10

docker compose stop                   # preserve all data/volumes
```

A resumed suite skips only PASS runs associated with the same dataset/config hash. A failed golden run prevents the matrix from running. `FAIL`/`INVALID` artifacts are retained. Results are in `results/suite_<hash>/`, including exact input, offsets, producer journal, resource observations, checkpoints, per-sink snapshots, oracle differences, raw latency CSV and suite summary/report.

## Deploy on a larger server

Transfer this project **including `data/`, `artifacts/research/` and `results/` if you want existing evidence**, but create a fresh `.env` on the server. Use `rsync -a --partial` so large files can resume. Keep original archives and manifest together. Re-run `./run.sh audit` after transfer. For stronger integrity checks:

```bash
uv run python -c 'from finstream.audit import audit; print(audit(full_hash=True))'
```

Review `configs/server.yaml`, adjust workers, physical CPU reservation, slice duration and timeouts for the server, then run `./run.sh --config configs/server.yaml --resume`. Successful server runs clean their service namespaces after evidence export; local light runs retain them for the dashboard. Each configured worker is a separate TaskManager; unsupported physical CPU/RAM budgets produce INVALID results. The default container settings cap memory and slots and are deliberately conservative. Increase `taskmanager.memory.process.size`, container memory limits, Kafka heap and ClickHouse server memory together if the measured state/backpressure requires it. Do not oversubscribe CPUs and call the result scale-out.

To transfer less data, copy only `data/raw/` (6.408 GB) and `data/manifest.json`, then restore locally on the server without downloading again:

```bash
python3 scripts/restore_data.py --root data
./run.sh prepare
```

The restore verifies the manifest, every archive SHA256, ZIP CRC and expanded SHA256. It recreates the same 24.558 GB UTC dataset. For remote browser access, forward localhost ports with SSH, for example `ssh -N -L 8000:127.0.0.1:8000 -L 3000:127.0.0.1:3000 USER@SERVER`.

To archive an already built environment for an offline server, use `docker save` for `finstream-flink:local`, `finstream-app:local`, `finstream-minio:local` and the pinned service images. Preserve `artifacts/image-lock.json` and use `docker load` on the server. Running Compose with `--no-build` then uses those imported images. Source-based rebuilding remains supported.

## What is measured

The local suite is a **bounded replay of a small sample over 26 hours**, with fixed per-kind sampling recorded in `input.json`. It checks global analytics, exact distinct windows, market OHLCV, hot/cold convergence and independent oracle agreement. Its throughput includes bounded-run overhead and is not sustained server capacity. Final-output latency includes window/watermark waiting; it does not establish a provisional p99 under two seconds. Server scale/recovery results are reported only after actual runs.

The 20–30 GB requirement reduces the proposal's six-month scope to 11 synchronized days. Research uses chronological whole-day splits with horizon purging. The genuine 28-day news baseline remains unavailable; the emerging-topics API flags that coverage boundary rather than manufacturing history. Trading results are observational research, with fees/slippage and no live orders.

See [architecture and semantics](docs/ARCHITECTURE.md), [benchmark protocol](docs/BENCHMARK.md), [delivery evidence](docs/DELIVERY.md), and the original [proposal](FinStream_Proposal_Revised.pdf).

## Source references

* [GDELT data](https://www.gdeltproject.org/data.html), [Events/Mentions/GKG joins](https://blog.gdeltproject.org/complex-queries-combining-events-eventmentions-and-gkg/)
* [Binance Public Data schemas, microsecond timestamps and checksum rules](https://github.com/binance/binance-public-data)
* [Flink 1.20 Kafka source/sink](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/connectors/datastream/kafka/)
* [PyIceberg configuration](https://py.iceberg.apache.org/configuration/)
* [ClickHouse ReplacingMergeTree](https://clickhouse.com/docs/engines/table-engines/mergetree-family/replacingmergetree)
* [MinIO official source and distribution](https://github.com/minio/minio)
