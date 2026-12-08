"""Independent hot/cold consumers of the versioned Flink output log.

Each consumer is a separate OS process so a fault experiment can SIGKILL it and start a replacement that resumes
from the Kafka offsets committed after the last acknowledged sink write (at-least-once). Logical correctness comes
from stable keys and versions: ClickHouse ReplacingMergeTree(version) + FINAL, Iceberg latest version per key.
"""
import csv
import json
import multiprocessing
import os
from pathlib import Path
import signal
import time
import traceback
import uuid

import pyarrow as pa
import pyarrow.parquet as pq
import requests

from .oracle import KEYS, VALUES
from .replay import transient
from .services import catalog, ch, init_ch, namespace

OUT_SCHEMA = pa.schema([(k,pa.string() if k in ('metric','dimension') else pa.float64() if k in VALUES[2:] else pa.bool_() if k=='is_final' else pa.int64())
                        for k in ['metric','dimension','window_minutes','window_end',*VALUES,'version','is_final','max_producer_ms','emit_ms']])
DEFAULTS = {'hot_batch_rows':50_000,'hot_batch_seconds':2.0,'probe_keys':50,'cold_batch_rows':500_000,'cold_batch_seconds':30.0,
            'collector_batch_rows':200_000}


def output_topic(run_id):
    return 'fs_'+run_id+'_out'


def _quoted(value):
    return "'"+str(value).replace("\\","\\\\").replace("'","\\'")+"'"


def _cold_table(run_id):
    from pyiceberg.partitioning import PartitionSpec, PartitionField
    from pyiceberg.schema import Schema
    from pyiceberg.transforms import IdentityTransform
    from pyiceberg.types import NestedField,StringType,LongType,DoubleType,BooleanType
    db = namespace(run_id)
    cat = catalog()
    cat.create_namespace_if_not_exists(db)
    def ice_type(field):
        return StringType() if pa.types.is_string(field.type) else DoubleType() if pa.types.is_floating(field.type) else BooleanType() if pa.types.is_boolean(field.type) else LongType()
    schema = Schema(*[NestedField(i,f.name,ice_type(f),required=False) for i,f in enumerate(OUT_SCHEMA,1)])
    return cat.create_table_if_not_exists(f'{db}.outputs',schema=schema,
        partition_spec=PartitionSpec(PartitionField(source_id=schema.find_field('window_minutes').field_id,
                                    field_id=1000,transform=IdentityTransform(),name='window_minutes_partition')))


def consume(run_id, mode, directory, attempt, finished, settings, timeout_s):
    """Sink process body. Commits Kafka offsets only after the sink acknowledged the batch."""
    from confluent_kafka import Consumer, TopicPartition
    directory = Path(directory)
    settings = {**DEFAULTS, **(settings or {})}
    topic = output_topic(run_id)
    db = namespace(run_id)
    consumer = Consumer({'bootstrap.servers':os.getenv('KAFKA_BOOTSTRAP','127.0.0.1:19092'),'group.id':f'{topic}_{mode}',
                         'auto.offset.reset':'earliest','broker.address.family':'v4','enable.auto.commit':False,
                         'enable.auto.offset.store':False,'max.poll.interval.ms':900000,'fetch.max.bytes':104857600})
    evidence = {'mode':mode,'attempt':attempt,'pid':os.getpid(),'started_ms':time.time_ns()//1_000_000,'batches':0,'rows':0}
    latency_file = writer = table = None
    try:
        if mode == 'hot':
            init_ch(run_id)
            latency_file = (directory/f'final_latency_a{attempt}.csv').open('w')
            latency = csv.DictWriter(latency_file,fieldnames=['metric','window_minutes','window_end','version','max_producer_ms','emit_ms',
                                                             'inserted_ms','query_visible_ms','insert_latency_ms','visible_latency_ms'])
            latency.writeheader()
        elif mode == 'cold':
            table = _cold_table(run_id)
        consumer.subscribe([topic])
        rows, last_offsets, buffer_started = [], {}, time.monotonic()
        limit = {'hot':settings['hot_batch_rows'],'cold':settings['cold_batch_rows'],'kafka':settings['collector_batch_rows']}[mode]
        wait = {'hot':settings['hot_batch_seconds'],'cold':settings['cold_batch_seconds'],'kafka':5.0}[mode]
        deadline = time.monotonic()+timeout_s

        def flush():
            nonlocal rows, last_offsets, writer
            if not rows:
                return
            arrow = pa.Table.from_pylist(rows,schema=OUT_SCHEMA)
            started = time.monotonic()
            while True:
                try:
                    if mode == 'hot':
                        batch_id = uuid.uuid4().hex
                        ch(f'INSERT INTO {db}.attempts FORMAT JSONEachRow','\n'.join(json.dumps({'partition':p,'offset':o,'batch':batch_id,'attempt':attempt})
                                                                                   for p,o in sorted(offsets_in_batch)))
                        ch(f'INSERT INTO {db}.outputs FORMAT JSONEachRow','\n'.join(json.dumps(r) for r in rows))
                        inserted_ms = time.time_ns()//1_000_000
                        # Probe a bounded sample of keys/versions: insert acknowledgement is not assumed to mean visible.
                        sample = list({tuple(r[k] for k in KEYS)+(r['version'],):r for r in rows}.values())
                        step = max(1,len(sample)//settings['probe_keys'])
                        sample = sample[::step][:settings['probe_keys']]
                        probes = ','.join('('+','.join([_quoted(r['metric']),_quoted(r['dimension']),str(r['window_minutes']),str(r['window_end']),str(r['version'])])+')' for r in sample)
                        visible = int(ch(f'SELECT count() FROM (SELECT DISTINCT metric,dimension,window_minutes,window_end,version FROM {db}.outputs FINAL WHERE (metric,dimension,window_minutes,window_end,version) IN ({probes}))'))
                        if visible != len(sample):
                            raise RuntimeError('Query visibility probe missing keys')
                        visible_ms = time.time_ns()//1_000_000
                        for r in sample:
                            latency.writerow({**{k:r[k] for k in ['metric','window_minutes','window_end','version','max_producer_ms','emit_ms']},
                                              'inserted_ms':inserted_ms,'query_visible_ms':visible_ms,
                                              'insert_latency_ms':inserted_ms-r['max_producer_ms'],'visible_latency_ms':visible_ms-r['max_producer_ms']})
                        latency_file.flush()
                    elif mode == 'cold':
                        table.append(arrow)
                    else:
                        if writer is None:
                            writer = pq.ParquetWriter(directory/f'kafka_physical_a{attempt}.parquet',OUT_SCHEMA,compression='zstd')
                        writer.write_table(arrow)
                    break
                except Exception:
                    if time.monotonic()-started > float(settings.get('sink_retry_s',300)):
                        raise
                    time.sleep(2)
            consumer.commit(asynchronous=False,offsets=[TopicPartition(topic,p,o+1) for p,o in last_offsets.items()])
            evidence['batches'] += 1; evidence['rows'] += len(rows)
            rows, last_offsets = [], {}
            offsets_in_batch.clear()

        offsets_in_batch = set()
        while time.monotonic() < deadline:
            messages = consumer.consume(num_messages=20000,timeout=1.0)
            for m in messages:
                if m.error():
                    if transient(m.error()):
                        continue
                    raise RuntimeError(str(m.error()))
                rows.append(json.loads(m.value()))
                last_offsets[m.partition()] = max(last_offsets.get(m.partition(),-1),m.offset())
                offsets_in_batch.add((m.partition(),m.offset()))
            if len(rows) >= limit or (rows and time.monotonic()-buffer_started >= wait):
                flush(); buffer_started = time.monotonic()
            if not rows:
                buffer_started = time.monotonic()
            if finished.is_set() and not messages:
                flush()
                parts = consumer.assignment()
                if parts and all(max(0,p.offset) >= consumer.get_watermark_offsets(TopicPartition(topic,p.partition),timeout=10,cached=False)[1]
                                 for p in consumer.position(parts)):
                    break
        else:
            raise TimeoutError(f'{mode} sink did not settle within {timeout_s}s')
        if writer:
            writer.close()
        if table is not None:
            table.refresh()
            evidence['snapshot_id'] = table.current_snapshot().snapshot_id if table.current_snapshot() else None
        evidence['finished_ms'] = time.time_ns()//1_000_000
        (directory/f'{mode}_sink_a{attempt}.json').write_text(json.dumps(evidence,indent=2))
    except Exception as exc:
        (directory/f'{mode}_error_a{attempt}.txt').write_text(f'{type(exc).__name__}: {exc}\n'+traceback.format_exc())
        raise SystemExit(1)
    finally:
        if latency_file:
            latency_file.close()
        consumer.close()


class SinkManager:
    """Starts, kills and restarts sink consumer processes for one run."""
    def __init__(self, run_id, directory, modes, settings=None, timeout_s=3600):
        self.ctx = multiprocessing.get_context('spawn')
        self.finished = self.ctx.Event()
        self.run_id, self.directory, self.settings, self.timeout_s = run_id, str(directory), settings or {}, timeout_s
        self.modes = list(modes)
        self.processes, self.attempts, self.events = {}, {m:0 for m in self.modes}, []

    def start(self, mode):
        self.attempts[mode] += 1
        process = self.ctx.Process(target=consume,name=f'sink-{mode}',daemon=False,
                                   args=(self.run_id,mode,self.directory,self.attempts[mode],self.finished,self.settings,self.timeout_s))
        process.start()
        self.processes[mode] = process
        self.events.append({'event':'start','mode':mode,'attempt':self.attempts[mode],'pid':process.pid,'wall_ms':time.time_ns()//1_000_000})

    def start_all(self):
        for mode in self.modes:
            self.start(mode)

    def kill(self, mode):
        process = self.processes[mode]
        os.kill(process.pid, signal.SIGKILL)
        process.join(30)
        event = {'event':'kill','mode':mode,'attempt':self.attempts[mode],'pid':process.pid,'signal':'SIGKILL','wall_ms':time.time_ns()//1_000_000}
        self.events.append(event)
        return event

    def errors(self):
        found = []
        for path in Path(self.directory).glob('*_error_a*.txt'):
            found.append(path.name+': '+path.read_text().splitlines()[0])
        for mode, process in self.processes.items():
            if process.exitcode not in (None, 0) and not any(e['event']=='kill' and e['mode']==mode and e['attempt']==self.attempts[mode] for e in self.events):
                found.append(f'{mode} sink exited with {process.exitcode}')
        return found

    def finish(self, timeout_s):
        self.finished.set()
        deadline = time.monotonic()+timeout_s
        for process in self.processes.values():
            process.join(max(1,deadline-time.monotonic()))
        alive = [m for m,p in self.processes.items() if p.is_alive()]
        for mode in alive:
            self.processes[mode].terminate()
        Path(self.directory,'sink_processes.json').write_text(json.dumps(self.events,indent=2))
        if alive:
            raise TimeoutError(f'Sink processes did not settle: {alive}')

    def stop(self):
        self.finished.set()
        for process in self.processes.values():
            if process.is_alive():
                process.terminate(); process.join(10)


def export_hot(run_id, path):
    """Logical hot view (ReplacingMergeTree FINAL), streamed as Parquet without loading it in Python."""
    query = (f'SELECT metric,dimension,window_minutes,window_end,count,sources,open,high,low,close,volume,buy_volume,sell_volume,'
             f'toInt64(version) version,is_final,max_producer_ms,emit_ms FROM {namespace(run_id)}.outputs FINAL FORMAT Parquet')
    with requests.post(os.getenv('CLICKHOUSE_URL','http://localhost:8123'),params={'output_format_parquet_string_as_string':1},
                       data=query.encode(),auth=('finstream',os.environ['CLICKHOUSE_PASSWORD']),stream=True,timeout=3600) as response:
        if not response.ok:
            raise RuntimeError(f'ClickHouse export failed: {response.text[:2000]}')
        with open(path,'wb') as out:
            for chunk in response.iter_content(8*1024*1024):
                out.write(chunk)


def hot_digest(run_id):
    from .oracle import DIGEST_LONG, DIGEST_DOUBLE
    rows = json.loads(ch(f'''SELECT metric,window_minutes,count() keys,sum(count) count,sum(sources) sources,
        sum(open) open,sum(close) close,sum(volume) volume FROM {namespace(run_id)}.outputs FINAL GROUP BY metric,window_minutes
        SETTINGS output_format_json_quote_64bit_integers=0 FORMAT JSON'''))['data']
    return {f"{r['metric']}|{r['window_minutes']}":{k:(int(r[k]) if k in DIGEST_LONG else float(r[k])) for k in DIGEST_LONG+DIGEST_DOUBLE} for r in rows}


def export_cold(run_id, path):
    """Latest version per logical key from the committed Iceberg snapshot, streamed batch by batch."""
    from .prepare import connection, sqlstr
    table = catalog().load_table(f'{namespace(run_id)}.outputs')
    physical = Path(str(path)+'.physical.parquet')
    writer = None
    rows = 0
    for batch in table.scan().to_arrow_batch_reader():
        if writer is None:
            writer = pq.ParquetWriter(physical,batch.schema,compression='zstd')
        writer.write_batch(batch); rows += batch.num_rows
    if writer is None:
        pq.write_table(pa.Table.from_pylist([],schema=OUT_SCHEMA),physical)
    else:
        writer.close()
    con = connection()
    keys = ','.join(KEYS)
    con.execute(f'''COPY (SELECT * EXCLUDE(rn) FROM (SELECT *,row_number() OVER(PARTITION BY {keys}
      ORDER BY version DESC,emit_ms DESC) rn FROM read_parquet({sqlstr(physical)})) WHERE rn=1) TO {sqlstr(path)} (FORMAT PARQUET)''')
    logical = con.execute(f'SELECT count(*) FROM read_parquet({sqlstr(path)})').fetchone()[0]
    con.close()
    physical.unlink()
    return {'physical_rows':rows,'logical_rows':logical}


def collector_export(directory, path):
    """Logical view of the Kafka-output collector (sink=kafka)."""
    from .prepare import connection, sqlstr
    files = sorted(Path(directory).glob('kafka_physical_a*.parquet'))
    con = connection()
    source = 'read_parquet(['+','.join(sqlstr(f) for f in files)+'])'
    con.execute(f'''COPY (SELECT * EXCLUDE(rn) FROM (SELECT *,row_number() OVER(PARTITION BY {','.join(KEYS)}
      ORDER BY version DESC,emit_ms DESC) rn FROM {source}) WHERE rn=1) TO {sqlstr(path)} (FORMAT PARQUET)''')
    physical = con.execute(f'SELECT count(*) FROM {source}').fetchone()[0]
    con.close()
    return {'physical_rows':physical}


def hot_semantics(run_id):
    """Physical vs logical rows and sink redelivery (offsets inserted more than once).

    Distinct counts use 64-bit cityHash of the key tuple: exact tuples of >100M rows exceed the server's memory,
    and the collision probability for n=1.2e8 keys is ~n^2/2^65 = 4e-4 (it could only under-count by one).
    """
    db = namespace(run_id)
    settings = 'SETTINGS max_bytes_before_external_group_by=4000000000, output_format_json_quote_64bit_integers=0'
    out = json.loads(ch(f'''SELECT count() physical_rows,
        uniqExact(cityHash64(metric,dimension,window_minutes,window_end)) logical_keys,
        uniqExact(cityHash64(metric,dimension,window_minutes,window_end,version,count,sources)) distinct_payloads
        FROM {db}.outputs {settings} FORMAT JSON'''))['data'][0]
    attempts = json.loads(ch(f'''SELECT count() offset_inserts,uniqExact(cityHash64(partition,offset)) distinct_offsets,
        uniqExact(attempt) consumer_attempts FROM {db}.attempts {settings} FORMAT JSON'''))['data'][0]
    return {**{k:int(v) for k,v in out.items()},**{k:int(v) for k,v in attempts.items()},
            'redelivered_offsets':int(attempts['offset_inserts'])-int(attempts['distinct_offsets'])}
