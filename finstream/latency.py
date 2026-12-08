"""Latency evidence.

* Source-to-processed (per raw record, sampled every N seq): Kafka producer timestamp -> Flink source read ->
  parsed and deduplicated by Flink. Independent of windows and sinks.
* Final-window visibility (per output key, sampled per sink batch): max producer timestamp of the inputs that
  contributed -> ClickHouse insert acknowledged -> SELECT FINAL sees the key/version. Includes window and
  watermark waiting, so it measures result freshness, not per-record processing.

Producer timestamps are only meaningful when the producer runs during the job (paced/rate runs); for a pre-seeded
drain backlog they measure backlog age and are reported as such.
"""
import json
import os
from pathlib import Path
import time

import pyarrow as pa
import pyarrow.parquet as pq

from .prepare import connection, sqlstr
from .replay import transient


def drain_topic(topic, timeout_s=600):
    """Read a bounded topic from the beginning to the end offsets observed now."""
    from confluent_kafka import Consumer, TopicPartition
    c = Consumer({'bootstrap.servers':os.getenv('KAFKA_BOOTSTRAP','127.0.0.1:19092'),'group.id':topic+'_export',
                  'broker.address.family':'v4','enable.auto.commit':False,'auto.offset.reset':'earliest'})
    try:
        meta = c.list_topics(topic,timeout=30).topics.get(topic)
        if meta is None or meta.error is not None:
            return
        parts = list(meta.partitions)
        bounds = {p:c.get_watermark_offsets(TopicPartition(topic,p),timeout=30)[1] for p in parts}
        c.assign([TopicPartition(topic,p,0) for p in parts])
        seen = {p:0 for p in parts}
        deadline = time.monotonic()+timeout_s
        while any(seen[p] < bounds[p] for p in parts):
            if time.monotonic() > deadline:
                raise TimeoutError(f'{topic} did not drain')
            for m in c.consume(num_messages=10000,timeout=1):
                if m.error():
                    if transient(m.error()):
                        continue
                    raise RuntimeError(str(m.error()))
                if m.offset() < bounds[m.partition()]:
                    yield m.value()
                seen[m.partition()] = m.offset()+1
    finally:
        c.close()


SCHEMA = pa.schema([('seq',pa.int64()),('kind',pa.string()),('partition',pa.int32()),('offset',pa.int64()),
                    ('producer_ms',pa.int64()),('ingest_ms',pa.int64()),('processed_ms',pa.int64()),('event_us',pa.int64())])


def source_latency(topic, directory, scope):
    directory = Path(directory)
    path = directory/'latency_source.parquet'
    writer = pq.ParquetWriter(path,SCHEMA,compression='zstd')
    batch = []
    for value in drain_topic(topic):
        batch.append(json.loads(value))
        if len(batch) >= 100_000:
            writer.write_table(pa.Table.from_pylist(batch,schema=SCHEMA)); batch = []
    writer.write_table(pa.Table.from_pylist(batch,schema=SCHEMA)); writer.close()
    con = connection()
    def stats(where='TRUE'):
        return con.execute(f'''SELECT count(*) n,
          quantile_cont(ingest_ms-producer_ms,[.5,.95,.99,.999]) kafka_to_flink,
          quantile_cont(processed_ms-ingest_ms,[.5,.95,.99,.999]) flink_processing,
          quantile_cont(processed_ms-producer_ms,[.5,.95,.99,.999]) source_to_processed,
          max(processed_ms-producer_ms) max_ms
          FROM read_parquet({sqlstr(path)}) WHERE {where}''').fetchone()
    def shape(row):
        n, a, b, c, m = row
        names = ['p50','p95','p99','p999']
        return {'n':n,'kafka_to_flink_ms':dict(zip(names,a or [])),'flink_processing_ms':dict(zip(names,b or [])),
                'source_to_processed_ms':dict(zip(names,c or [])),'max_source_to_processed_ms':m}
    kinds = [k for (k,) in con.execute(f'SELECT DISTINCT kind FROM read_parquet({sqlstr(path)}) ORDER BY 1').fetchall()]
    summary = {'scope':scope,'overall':shape(stats()),'by_kind':{k:shape(stats(f"kind={sqlstr(k)}")) for k in kinds},
               'definition':'producer CreateTime -> Flink source read -> parsed+deduplicated; sampled by seq modulo N'}
    con.close()
    (directory/'latency_source.json').write_text(json.dumps(summary,indent=2))
    return summary


def final_latency(directory):
    files = sorted(Path(directory).glob('final_latency_a*.csv'))
    if not files:
        return {}
    con = connection()
    source = 'read_csv_auto(['+','.join(sqlstr(f) for f in files)+'])'
    try:
        rows = con.execute(f'''SELECT metric,window_minutes,count(*) n,
          quantile_cont(insert_latency_ms,.5) insert_p50,quantile_cont(visible_latency_ms,.5) p50,
          quantile_cont(visible_latency_ms,.95) p95,quantile_cont(visible_latency_ms,.99) p99,quantile_cont(visible_latency_ms,.999) p999
          FROM {source} GROUP BY ALL ORDER BY ALL''').fetchall()
    except Exception:
        rows = []
    con.close()
    summary = {'scope':'final windows incl. window+watermark wait; ClickHouse SELECT FINAL probe of sampled keys',
               'groups':[dict(zip(['metric','window_minutes','n','insert_p50_ms','visible_p50_ms','visible_p95_ms','visible_p99_ms','visible_p999_ms'],r)) for r in rows]}
    (Path(directory)/'latency_final.json').write_text(json.dumps(summary,indent=2))
    return summary
