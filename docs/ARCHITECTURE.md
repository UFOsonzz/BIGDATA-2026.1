# FinStream architecture and time contract

The delivery follows `FinStream_Proposal_Revised.pdf`, with the user's 20–30 GB raw expansion budget taking precedence over the proposed six-month collection. The dataset is whatever complete, synchronized UTC days `data/manifest.json` records (see `finstream audit`): all 96 daily GDELT slots for Events, Mentions and GKG, plus full daily historical **Spot Trades**, not aggregate trades, for BTCUSDT/ETHUSDT/SOLUSDT. No component assumes a particular number of days.

```mermaid
flowchart LR
  G[GDELT masterfilelist] --> D[Checksum and CRC downloader]
  B[Binance daily Trades + SHA256] --> D
  D --> R[Immutable ZIP + extracted TSV/CSV + manifest]
  R --> P[Typed Parquet Silver + DLQ]
  P --> K[Per-run Kafka bounded offsets / paced replay]
  K --> F[Flink event-time dedup + exact incremental windows + OHLCV]
  F --> O[Versioned output Kafka log]
  O --> H[Independent hot consumer: ClickHouse]
  O --> C[Independent cold consumer: Iceberg on MinIO]
  H --> GD[Gold: topic bursts, concentration, bars]
  P --> Q[Independent DuckDB SQL oracle]
  Q --> V[Full key/value diff against both sink snapshots]
  H --> A[FastAPI + Grafana]
  P --> M[Purged chronological research: Ridge M0-M3]
```

## Data identity and clocks

* Input identity is `(source, archive SHA256, row index)` in raw storage. The download manifest records raw row counts, publisher checksums, expanded hashes and exact sizes.
* News observation time is the UTC timestamp in the **file name**. `SQLDATE` in Events can refer to much older occurrences and is never used to synchronize collection. Original DATEADDED/DATE/MentionTimeDate are retained in `original_time`.
* News source availability is conservatively estimated as file observation time + **900 seconds**. This is a declared historical assumption, not measured news publication latency. Market availability equals trade timestamp.
* Binance 2025 Spot timestamps remain integer microseconds in Silver, ordering and OHLC ties. Flink assigns event-time in milliseconds but compares the retained `(event_us, trade_id)` for OHLC.
* Replay follows a stable `(available_us, kind, id)` order. IDs are deterministically partitioned by SHA256 of `(kind,id)`. All copies of an ID go to the same input partition. Offset stops are frozen before submission.
* Market OHLCV uses bars `[minute_start, minute_end)`. News windows are `[end-size, end)`, sliding 15 minutes. Windows after replay cutoff are suppressed. Windows near dataset start may have partial history; finalization does not imply complete historical coverage.
* Unified input uses a conservative 20-minute bounded-disorder watermark and 60-second partition idleness. Source-specific 5-second market watermarks are a server tuning extension, not claimed as the current configuration. Bounded source completion advances the final watermark and flushes sinks without inventing future observations.

## Streaming state and aggregation

Flink keeps dedup state per `(kind,id)` for 49 event-time hours, longer than the largest analytical window and disorder budget. Kafka source watermarks are generated per input partition before streams are merged. The exact same parser, source, dedup and analytical graph is used across sink experiments. State is RocksDB, checkpoints go to MinIO, UIDs remain stable within a job, and recovery uses the Flink checkpoint rather than resetting Kafka input.

Country and CAMEO counts are distinct event IDs. GKG themes/entities count distinct article URLs. Mentions and per-event media attention use the mention composite key; distinct media articles are also emitted. Actors are normalized to lowercase. Geography uses explicit missing-coordinate counts and 5-degree cells; HHI is computed from the full country distribution. FIPS-like GDELT country codes are retained, not silently relabeled ISO codes.

Three exact operators compute the same sliding distinct counts. **Incremental** (default): one presence record per (metric, dimension, member) and 15-minute pane; when a member first appears in a pane, the operator emits +1/−1 deltas for exactly the window ends whose coverage it newly enters, and a keyed prefix-sum counter emits each window when the watermark passes its end. State is O(distinct members × panes they occur in), independent of the 96 overlapping 24-hour windows. **Naive** windows retain ID and source sets per window; **cascading** windows union exact 15-minute pane sets across 4 or 96 panes. All three are tested against brute force and against each other; naive/cascading are kept for comparison on sampled slices. Media metrics are restricted to 15/60-minute windows (`metric_windows`) to bound output size. Top-K and HHI are recomputed from complete counts. No approximate sketch is presented as exact.

## Storage and delivery semantics

Bronze is the immutable raw archive set in MinIO (`s3://finstream/<dataset>/raw/...`, sha256-checked before upload, size-checked after) plus the Iceberg inventory `bronze.raw_files`. Silver is typed Parquet registered in Iceberg tables `silver.<kind>`; `lake-load` checks that the committed Iceberg record count equals the validated row count. Gold (`finstream gold RUN_ID`) holds topic bursts with the cumulative baseline, country concentration, news activity and market bars per verified run, in Iceberg `gold.*` (with `run_id`) and in the run's ClickHouse database.

The cold sink is **Apache Iceberg**, with metadata tracked in a persistent SQL catalog and Parquet objects in MinIO. The hot sink is ClickHouse `ReplacingMergeTree(version)` partitioned by UTC output date, with logical key `(metric,dimension,window_minutes,window_end)`. Readers use `FINAL`. Both sinks independently consume the Flink versioned Kafka output log; hot visibility does not wait for an Iceberg commit. This delivery uses external sink consumers rather than the proposal's direct Flink Iceberg connector.

Kafka output and external sink delivery are **at least once physically**. Duplicate physical attempts are recorded; logical views converge by stable key and version. There is no atomic transaction spanning ClickHouse and Iceberg. A Flink exactly-once checkpoint does not change that boundary. Sink consumers commit Kafka offsets only after sink acknowledgements. Incomplete or failed runs retain all evidence.

## Research scope

All three assets receive a feature row at every 15-minute decision, including zero-news decisions. Features use estimated news availability and closed historical market bars. Outcomes at 15m/1h/24h are separate future joins and remain missing until sufficient price coverage exists. Splits are chronological whole UTC days (60/20/20 of the available days) with horizon purging and train-only scaling. This differs explicitly from the January–June split in the proposal.

The Flink research branch builds availability-time first-seen article features, closed-minute market context and separate horizon outcomes. Frozen Ridge coefficients are used only after validation ends and after the feature warm-up (the longest news window, 1440 minutes); earlier signals carry `feature_warmup_ready=false`. The same replay input is evaluated in independent SQL to compare online feature values and outcomes.

Emerging topics use a cumulative causal baseline (all complete prior windows of the same length since the start of the replayed data, absent topics as zero share) instead of a fixed look-back period; below the minimum history the API returns `baseline_not_ready`. PMI learning, provisional corrections and live WebSocket ingestion are not treated as validated features.

## Deployment

`deploy/k8s` (kustomize) runs the whole stack on Kubernetes: Kafka (KRaft StatefulSet, broker ids from pod
ordinals), MinIO (distributed StatefulSet), ClickHouse (StatefulSet), Flink session cluster (JobManager and
TaskManager Deployments, RocksDB state on local `emptyDir`, checkpoints in MinIO), the runner pod (harness,
producer, oracle, API sidecar, kubectl with a namespaced service account), Prometheus with pod discovery, Grafana
and kafka-exporter. Overlays: `kind` (single node, one replica each, local `data/` mounted) and `gke` (three node
pools, required anti-affinity for TaskManagers and Kafka brokers, SSD volumes for Kafka and the runner). The same
Python code drives Compose (`FINSTREAM_PLATFORM=compose`) and Kubernetes (`k8s`) through `finstream/cluster.py`.
