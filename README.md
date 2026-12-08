# FinStream

GDELT global news analytics + BTC/ETH/SOL market research on Kafka, Apache Flink, ClickHouse, Iceberg/MinIO,
DuckDB, Prometheus/Grafana — deployable on Kubernetes (kind locally, GKE remotely) or Docker Compose.

The dataset is defined by `data/manifest.json` (synchronized complete UTC days of GDELT Events/Mentions/GKG and
Binance Spot trades, 20–30 GB expanded; `finstream audit` prints its range and size). Nothing in the pipeline,
benchmark or API assumes how many days it spans: windows, baselines and splits are derived from the data.

## Deploy and run on a remote Kubernetes cluster (GKE)

Requirements on the workstation: `gcloud` (authenticated, billing-enabled project) and `kubectl`. Images are built
on Cloud Build (`deploy/k8s/cloudbuild.yaml`), so no local Docker is needed. The script checks the CPU/SSD quotas.

```bash
export GCP_PROJECT=my-project GCP_REGION=asia-southeast1      # optional: INFRA_MACHINE, FLINK_MACHINE, FLINK_NODES ...
deploy/k8s/scripts/up-gke.sh          # cluster (1 infra + 4 worker nodes), Cloud Build images, apply manifests
deploy/k8s/scripts/remote.sh upload   # stream data/raw + manifest to the runner volume, verify + restore
deploy/k8s/scripts/remote.sh prepare  # Silver Parquet -> audit -> research -> full Bronze/Silver lake-load
deploy/k8s/scripts/remote.sh preflight
deploy/k8s/scripts/remote.sh suite configs/remote.yaml        # detached; follow with: remote.sh logs suite
deploy/k8s/scripts/remote.sh gold RUN_ID                      # Gold tables of a verified run (e.g. golden_full_*)
deploy/k8s/scripts/remote.sh fetch                            # copy results/ + artifacts/ to ./remote-results
deploy/k8s/scripts/remote.sh ui       # port-forward API :8000, Grafana :3000, Prometheus :9090, Flink :8081
deploy/k8s/scripts/down-gke.sh --yes --registry   # delete the cluster, its disks and the images when finished
```

`remote.sh download` downloads the dataset inside the cluster instead of uploading it (a new manifest).

Cluster layout (`deploy/k8s`): Kafka 3 brokers (KRaft, replication 3, min ISR 2), MinIO 4-node distributed,
ClickHouse, Flink JobManager + TaskManager Deployment, runner pod (harness, producer, DuckDB oracle) with the API
as a sidecar, Prometheus (pod discovery), Grafana, kafka-exporter. Node pools: `infra` (one n2-highmem-16 node with
every service except the TaskManagers) and `flink` (4 × e2-standard-4, tainted, one TaskManager per node: a
worker is a whole machine, so the 1/2/4-worker scale points run on 1/2/4 dedicated nodes). Secrets come from the local
`.env` (`scripts/bootstrap.sh` generates it) and are never rendered into manifests or images.

## Deploy on a single VPS (k3s)

```bash
export FINSTREAM_SSH=root@HOST FINSTREAM_SSH_KEY=~/.ssh/KEY
deploy/k8s/scripts/up-single.sh        # Docker + k3s (static CPU manager), rsync source, build images, size + apply
deploy/k8s/scripts/remote.sh download  # then: prepare, preflight, suite configs/single.yaml, gold, fetch, ui
```

`size_single.py` reserves CPU/RAM for Kafka (3 brokers), MinIO, ClickHouse, JobManager, monitoring and the runner,
then cuts the rest into TaskManagers of 2 exclusive vCPU (Guaranteed pods) and writes `configs/single.yaml` with
worker levels that fit. Scale-out on one host shares memory bandwidth, disk and network and is reported as such.

## Local smoke environment (kind)

```bash
deploy/k8s/scripts/up-kind.sh                     # kind cluster + metrics-server + images + manifests
deploy/k8s/scripts/remote.sh prepare              # only if data/ has not been prepared yet
deploy/k8s/scripts/remote.sh suite configs/smoke.yaml
```

kind mounts the repository's `data/` directory into the node (no copy). The Iceberg catalog and lake-load
checkpoint live on the cluster volume (`FINSTREAM_CATALOG_DIR`), so each cluster's object store gets its own.

The smoke suite samples the whole period (a few records per minute) and exercises every path: golden exactness
with the incremental, naive and cascading window operators, digest verification, kafka/clickhouse sinks, scaling,
rate limiting and a sink-consumer fault. It proves wiring and exactness, not capacity.

Docker Compose is still supported for development (`./run.sh`, default `configs/smoke.yaml`, `FINSTREAM_PLATFORM=compose`).

## Commands (`finstream …`, inside the runner or via `uv run`)

```text
download | prepare | audit | research          acquisition, typed Silver Parquet + DLQ, integrity, research models
lake-load [--workers N]                         verified parallel Bronze/Silver promotion (sha256, object size, Iceberg row counts)
preflight --config C                            health, worker budget, partitions, free disk
suite --config C [--resume] [--only GLOB]       benchmark phases; golden gate first
gold RUN_ID                                     Gold tables (topic bursts, concentration, activity, bars) -> ClickHouse + Iceberg
emerging RUN_ID [--window 60]                   Top-K emerging topics with the cumulative baseline
cleanup RUN_ID                                  one run's topics, ClickHouse DB, Iceberg namespace/gold rows, checkpoints
```

## What the benchmark measures (`configs/remote.yaml`)

1. **golden** (gate): the whole dataset through Kafka → Flink (incremental exact windows) → ClickHouse + Iceberg,
   compared key by key with the independent DuckDB oracle; online features vs SQL; emerging-topic ranking vs batch.
   Naive and cascading operators are checked for equivalence on a sampled slice of the same period.
2. **scale**: drain the same seeded backlog with 1/2/4 dedicated workers ×3 repeats. Throughput is measured both
   over the bounded run and in a steady-state window (warm-up then fixed measurement interval) from Flink's Kafka
   source positions; Kafka lag (`pendingRecords`, committed offsets), busy/backpressure per vertex, CPU/memory.
3. **rate**: rate-limited producer at 50/80/100 % of measured 4-worker capacity: lag, backpressure and
   source-to-processed latency of sampled raw records (separate from final-window visibility latency).
4. **windows / sinks**: window-size and downstream cost on identical input and resources.
5. **faults**: TaskManager killed during/after a checkpoint, sink consumer SIGKILL, ClickHouse pod and Kafka
   broker kill — each with detection/restore/catch-up times, reprocessed source records, sink redelivery, and the
   final result verified against the oracle (no loss, no logical duplicates).

Results: `results/suite_<hash>/<run>/` (offsets, metrics.jsonl, throughput.json, resources.jsonl, checkpoints,
latency, semantics, fault_report, verdicts) plus `aggregates.json` / `report.json` with median/min/max, speed-up
and efficiency. `python scripts/graphs.py && python scripts/report.py` turns them into plots and LaTeX tables.

Emerging topics use a **cumulative causal baseline**: every complete prior window of the same length since the
start of the replayed data (absent topics count as zero share). Below 8 history windows, or below 10 articles /
3 sources in the current window, the API answers `baseline_not_ready` instead of inventing history.

See [architecture and semantics](docs/ARCHITECTURE.md), [benchmark protocol](docs/BENCHMARK.md) and
[delivery status](docs/DELIVERY.md).

## Source references

* [GDELT data](https://www.gdeltproject.org/data.html), [Events/Mentions/GKG joins](https://blog.gdeltproject.org/complex-queries-combining-events-eventmentions-and-gkg/)
* [Binance Public Data schemas, microsecond timestamps and checksum rules](https://github.com/binance/binance-public-data)
* [Flink 1.20 Kafka source/sink](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/connectors/datastream/kafka/), [Flink on Kubernetes (standalone)](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/deployment/resource-providers/standalone/kubernetes/)
* [PyIceberg configuration](https://py.iceberg.apache.org/configuration/)
* [ClickHouse ReplacingMergeTree](https://clickhouse.com/docs/engines/table-engines/mergetree-family/replacingmergetree)
* [MinIO official source and distribution](https://github.com/minio/minio)
