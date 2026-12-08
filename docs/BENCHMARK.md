# Benchmark protocol

A suite YAML (`configs/remote.yaml`, `configs/smoke.yaml`) defines named input **slices**, a **baseline** run
configuration and ordered **phases** of experiments (baseline + overrides, repeated, shuffled within a phase with
a fixed seed). A `gate: true` phase must pass completely before later phases run. `finstream suite --resume`
skips experiments that already passed for the same dataset/code/config fingerprint; FAIL/INVALID runs are kept.

## Inputs and isolation

* Slices: `full: {}` is every row of the dataset; sampled slices (`per_minute`, `per_slot`) keep the whole
  period but cap rows per minute/slot. Optional `start`/`minutes` bounds exist but no shipped config uses them.
  Each slice is frozen once (`input.parquet` + hash, cutoff, rows by kind, raw-byte estimate).
* **Drain** runs read a shared, immutable seed topic `src_<input hash>_p<partitions>` published once with an
  idempotent producer; stop offsets per partition are planned from the input and checked against the topic end
  offsets. **Paced** runs (`rate`, `speed`) publish into a per-run topic while the job runs.
* Every run has its own output/late/research/latency topics, Flink consumer group, ClickHouse database, Iceberg
  namespace, checkpoints and evidence directory. `cleanup_after_pass` removes them after the evidence export.
* Partition check: parallelism ≤ input partitions and the topic must have exactly the configured partition count,
  otherwise the run is INVALID.

## Workers and resources

A worker is one TaskManager pod with a fixed CPU/memory request and `slots_per_worker` slots. On GKE the TaskManager
pool is tainted and a required anti-affinity places one TaskManager per node, so 1/2/4/8 workers are 1/2/4/8
dedicated nodes. The harness scales the Deployment, waits until exactly that many pods are Running and registered
with free slots, and rejects configurations beyond the pool's capacity (INVALID) unless `oversubscribe: true`
marks a diagnostic. `resources.jsonl` holds `kubectl top` per container and TaskManager JVM/CPU metrics.

## Correctness

* Oracle: DuckDB reads the frozen input, deduplicates independently and computes every sliding window with an
  interval (gaps-and-islands) formulation — each (key, member) contributes to the windows that contain any of its
  occurrences — which scales to the full dataset. It was cross-checked against window enumeration in tests.
* `verify: full` — full outer join on all logical keys (counts exact, floats relative 1e-8) for the ClickHouse
  logical view and the committed Iceberg snapshot, plus online features/outcomes and the emerging-topic ranking.
* `verify: digest` — per metric/window: number of keys, sums of counts/sources/open/close/volume, from Flink
  accumulators (blackhole sink), the Kafka collector or ClickHouse. Used where a full diff per repeat is
  unnecessary because the golden phase already verified the same job graph key by key.

## Throughput, lag and backpressure

`monitor.FlinkSampler` polls every 2 s: Kafka source position (`currentOffset` per partition, restore-safe),
`pendingRecords` (records between the source position and the end of the topic, i.e. Kafka lag), the Flink
consumer group's committed offsets, and busy/backpressured/idle ms per second for every vertex.

* `bounded_records_per_s` = input rows / (job end − submit): includes start-up and the final flush.
* `steady_state` = positions difference over `measure_s` (default 900 s) after `warmup_s` (default 300 s), or
  the longest available interval ≥ `min_measure_s` (`status` says which). Reported in records/s and GB/s of
  Kafka payload and of raw-input equivalent.
* Lag p50/p95/max over the measurement window, max operator backpressure, offered vs. achieved rate for paced runs.
* Speed-up and efficiency are computed from medians against the 1-worker group of the same phase and sink.

## Latency

* **Source-to-processed** (per raw record): every N-th record (`latency_every`) after parsing and dedup emits
  Kafka CreateTime → Flink source read → processed time. Meaningful for paced runs (producer runs during the job);
  for drain runs the value is backlog age and is labelled so.
* **Final-window visibility** (per output key): sampled keys per ClickHouse batch, from the max producer timestamp
  of the contributing inputs to the moment `SELECT … FINAL` sees the key/version. Includes window and watermark
  waiting, so it measures result freshness, not processing latency.

## Faults and processing semantics

`fault` = `tm_in_progress` | `tm_completed` (TaskManager pod force-deleted while checkpoint N is in progress /
right after N completed), `consumer` (SIGKILL of the ClickHouse sink consumer, restart after 10 s),
`clickhouse` (pod force-deleted), `kafka` (one broker pod force-deleted; replication 3, min ISR 2).
`fault_timeline.json` records trigger, kill, detection, restore and terminal events; `fault_report.json` derives
detection/restore/catch-up/total recovery time, source records reprocessed after restore (position rewind) and the
sink's redelivered offsets. The run passes only if the final logical result equals the oracle: nothing lost, no
logical duplicate. If the trigger is not reached, the run is INVALID, not skipped.

Semantics evidence per run (`semantics.json`): output topic messages vs. logical keys (duplicate emissions),
physical vs. logical ClickHouse rows, offsets inserted more than once by the sink. Flink state is exactly-once
w.r.t. checkpoints; the Kafka output log and external sinks are at-least-once physically and converge logically by
(key, version).

## Burst baseline

`finstream.burst`: q = N(topic)/max(1, N(all articles)) per window; the baseline is every complete prior window of
the same length since the replay start (cumulative mean/std, absent topics = 0). Ranking requires ≥ 8 history
windows, ≥ 10 articles and ≥ 3 sources; otherwise `baseline_not_ready`. The served ClickHouse ranking is compared
with an independent zero-filled DuckDB computation at several as-of times (`emerging_verdict.json`); the Gold
table `topic_bursts` uses running sums for every window.

## Disk and timeouts

`preflight` checks free disk against `min_free_disk_gb`; Kafka retention is unlimited during a run and topics are
deleted by cleanup; Flink keeps 3 checkpoints; RocksDB/local state lives in pod `emptyDir`. Every phase has explicit
`timeout_s`, `settle_timeout_s`, `scale_timeout_s` and `fault_timeout_s`; a timeout is a FAIL with evidence kept.
