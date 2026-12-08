# FinStream architecture and time contract

The delivery follows `FinStream_Proposal_Revised.pdf`, with the user's 20–30 GB raw expansion budget taking precedence over the proposed six-month collection. The committed dataset covers **2025-06-01 00:00:00 through 2025-06-12 00:00:00, exclusive, UTC**. It contains all 96 daily GDELT slots for Events, Mentions and GKG, plus full daily historical **Spot Trades**, not aggregate trades, for BTCUSDT/ETHUSDT/SOLUSDT.

```mermaid
flowchart LR
  G[GDELT masterfilelist] --> D[Checksum and CRC downloader]
  B[Binance daily Trades + SHA256] --> D
  D --> R[Immutable ZIP + extracted TSV/CSV + manifest]
  R --> P[Typed Parquet Silver + DLQ]
  P --> K[Per-run Kafka bounded offsets / paced replay]
  K --> F[Flink event-time dedup + exact global windows + OHLCV]
  F --> O[Versioned output Kafka log]
  O --> H[Independent hot consumer: ClickHouse]
  O --> C[Independent cold consumer: Iceberg on MinIO]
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

Naive windows retain ID and source sets for each output key. Cascading windows first create exact 15-minute pane sets, then union sets across 4 or 96 panes. This preserves distinct semantics when an article appears in multiple panes. Top-K and HHI are recomputed from complete counts. No approximate sketch is presented as exact.

## Storage and delivery semantics

Bronze is immutable ZIP/CSV/TSV storage on the host. Silver Parquet is typed and keeps source identifiers, both clocks and original timestamps. Gold consists of global metrics, market bars, features, outcomes and model artifacts.

The cold sink is **Apache Iceberg**, with metadata tracked in a persistent SQL catalog and Parquet objects in MinIO. The hot sink is ClickHouse `ReplacingMergeTree(version)` partitioned by UTC output date, with logical key `(metric,dimension,window_minutes,window_end)`. Readers use `FINAL`. Both sinks independently consume the Flink versioned Kafka output log; hot visibility does not wait for an Iceberg commit. This delivery uses external sink consumers rather than the proposal's direct Flink Iceberg connector.

Kafka output and external sink delivery are **at least once physically**. Duplicate physical attempts are recorded; logical views converge by stable key and version. There is no atomic transaction spanning ClickHouse and Iceberg. A Flink exactly-once checkpoint does not change that boundary. Sink consumers commit Kafka offsets only after sink acknowledgements. Incomplete or failed runs retain all evidence.

## Research scope

All three assets receive a feature row at every 15-minute decision, including zero-news decisions. Features use estimated news availability and closed historical market bars. Outcomes at 15m/1h/24h are separate future joins and remain missing until sufficient price coverage exists. The 11-day dataset uses whole-day chronological 60/20/20 splits with horizon purging and train-only scaling. This differs explicitly from the January–June split in the proposal.

The Flink research branch builds availability-time first-seen article features, closed-minute market context and separate horizon outcomes. Frozen Ridge coefficients are used only after validation ends and after a full 24-hour feature warm-up; earlier signals carry an explicit unavailable/history status. The same replay input is evaluated in independent SQL to compare online feature values and outcomes.

A genuine 28-day baseline cannot be estimated from 11 days. The API requires full coverage by default, exposes `insufficient_history`, and allows partial historical statistics only by explicit query parameter. PMI learning, provisional corrections, raw Bronze/Silver Iceberg replication, live WebSocket ingestion and the complete 49-run sustained benchmark suite are not treated as validated features. The delivered core is bounded research replay; deployment artifacts make further server experiments reproducible.
