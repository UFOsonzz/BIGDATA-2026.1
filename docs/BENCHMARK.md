# Benchmark protocols and evidence

`configs/light.yaml` runs a golden full-sink replay, exact cascading windows and a diagnostic without hot/cold sinks. It uses deterministic samples from a shared 26-hour UTC interval: one trade per asset/minute and one news record per kind/slot, including 24 hours of feature warm-up. The sampled input, cutoff and hash are frozen. Sampling is declared and does not replace the full downloaded data.

Each run has its own Kafka topics/group, ClickHouse database, Iceberg namespace, offset file, checkpoint evidence and output directory. Failures remain FAIL/INVALID and are not silently discarded. Resume skips PASS only for the same config/dataset hash. The golden oracle gate must pass before the matrix continues. Source offsets are bounded, and a completed job is followed by sink drain and snapshot verification.

## Correctness

The DuckDB oracle reads the replay input directly, deduplicates independently, enumerates sliding windows in SQL and computes OHLCV using ordered trade tuples. Verification performs a full outer join on all logical keys, compares integer counts exactly, and compares floating values with relative tolerance `1e-8`. It reports missing/extra/value differences and logical duplicates. Both ClickHouse's logical view and a committed Iceberg snapshot are checked. A canonical checksum is not a substitute for this comparison.

The default supported replay follows availability order with bounded disorder. For intentionally severe lateness beyond configured watermarks, export the Flink late stream and define an arrival-disposition-aware oracle before interpreting the result. The harness does not claim to have independently reconciled arbitrary adversarial late arrivals.

## Throughput and latency

Light runs report `input_rows / elapsed processing duration` for the entire bounded replay, including startup/settle effects. This is **not sustained capacity** and cannot be compared to a 5-minute warm-up plus 15-minute steady-state protocol. Producer acknowledgements/offered rate are recorded separately from Flink completion. No positive scaling claim follows from the local light suite.

ClickHouse latency samples retain contributing maximum producer timestamp, Flink emit timestamp, insert-ack wall time and the time a SELECT probe confirms the exact key/version exists. `visible_latency_ms` is an upper bound at the batch probe resolution. These are **final-window** latencies including watermark/window wait. They do not measure all source records or prove the proposal's provisional p99 <2s hypothesis. Report n and p50/p95/p99/p99.9 per metric/window; small groups are descriptive only.

`resources.jsonl` preserves Docker cgroup CPU/memory/network/disk snapshots. `resource_config.json` records CPU topology and any cpuset allocation. Single-host scale-out shares storage and memory bandwidth.

## Server experiments

`configs/server.yaml` expands to repeated bounded window, sink, paced and worker-count experiments. Increase the slice duration/caps only within RAM/disk budgets. The worker configurator rejects configurations exceeding physical cores or RAM, pins distinct worker CPUs and reserves infrastructure CPUs. Worker count is different from task parallelism. Existing local cluster settings are not labeled physical scale-out.

The server configuration is a repeatable **bounded** suite. A production-quality sustained 300s/900s capacity experiment requires a large enough backlog and a stable-interval measurement extension; do not rename bounded throughput as sustained throughput. Paced 1× on one day takes a day, and timeouts must be configured accordingly.

Fault configurations poll Flink checkpoint history and SIGKILL a worker while IN_PROGRESS or after COMPLETED; sink failure is separate. Trigger, checkpoint ID and kill/restart times are preserved. If the requested trigger is not observed, the run is INVALID. Server-only fault runs must be validated before reporting detection/restore/catch-up statistics. The current harness does not fabricate the complete breakdown from a restart timestamp.

## Cleanup

`./run.sh cleanup RUN_ID` deletes only that run's Kafka topics and ClickHouse database. The run's Iceberg tables, namespace and checkpoint prefix are also removed after export. Local evidence, source raw data and shared Bronze/Silver tables remain. The server configuration enables cleanup after successful runs; the light configuration retains serving data for inspection. `docker compose stop` stops services while preserving data. Never use `down -v` on the shared deployment unless all volumes are intentionally disposable.
