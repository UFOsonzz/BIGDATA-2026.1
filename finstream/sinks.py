"""Independent hot/cold consumers, commit offsets only after sink acknowledgement."""
import csv
import json
import os
from pathlib import Path
import threading
import time
import uuid

from confluent_kafka import Consumer, TopicPartition
import pyarrow as pa
import pyarrow.parquet as pq

from .services import catalog, ch, init_ch, namespace
from .oracle import KEYS, VALUES

OUT_SCHEMA = pa.schema([(k,pa.string() if k in ('metric','dimension') else pa.float64() if k in VALUES[2:] else pa.bool_() if k=='is_final' else pa.int64())
                        for k in ['metric','dimension','window_minutes','window_end',*VALUES,'version','is_final','max_producer_ms','emit_ms']])


def sink_worker(run_id, mode, directory, finished:threading.Event, error_list:list, timeout_s=1800):
    directory = Path(directory)
    topic = 'fs_'+run_id+'_out'
    consumer = Consumer({'bootstrap.servers':os.getenv('KAFKA_BOOTSTRAP','127.0.0.1:19092'),
                         'group.id':f'{topic}_{mode}','auto.offset.reset':'earliest',
                         'broker.address.family':'v4','enable.auto.commit':False,'enable.auto.offset.store':False})
    db = namespace(run_id)
    table = None
    try:
        if mode=='hot':
            init_ch(run_id)
        elif mode=='cold':
            from pyiceberg.partitioning import PartitionSpec, PartitionField
            from pyiceberg.transforms import IdentityTransform
            cat = catalog()
            cat.create_namespace_if_not_exists(db)
            # Integer microsecond window_end is an exact immutable partition key, shared across versions.
            from pyiceberg.schema import Schema
            from pyiceberg.types import NestedField,StringType,LongType,DoubleType,BooleanType
            def ice_type(field):
                return StringType() if pa.types.is_string(field.type) else DoubleType() if pa.types.is_floating(field.type) else BooleanType() if pa.types.is_boolean(field.type) else LongType()
            schema = Schema(*[NestedField(i,f.name,ice_type(f),required=False) for i,f in enumerate(OUT_SCHEMA,1)])
            table = cat.create_table_if_not_exists(f'{db}.outputs',schema=schema,
                partition_spec=PartitionSpec(PartitionField(source_id=schema.find_field('window_minutes').field_id,
                                            field_id=1000,transform=IdentityTransform(),name='window_minutes_partition')))
        consumer.subscribe([topic])
        batches = []
        writer = None
        latency = (directory/'latency.csv').open('w') if mode=='hot' else None
        csv_writer = csv.DictWriter(latency,fieldnames=['metric','window_minutes','window_end','version','max_producer_ms','emit_ms','inserted_ms','query_visible_ms','insert_latency_ms','visible_latency_ms']) if latency else None
        if csv_writer:
            csv_writer.writeheader()
        deadline = time.monotonic()+timeout_s
        while time.monotonic()<deadline:
            messages = consumer.consume(num_messages=20000 if mode=='cold' else 2000,timeout=1.0)
            for message in messages:
                if message.error():
                    raise RuntimeError(str(message.error()))
            if messages:
                rows = [json.loads(m.value()) for m in messages]
                arrow = pa.Table.from_pylist(rows,schema=OUT_SCHEMA)
                started = time.monotonic()
                while True:
                    try:
                        if mode=='hot':
                            batch_id = uuid.uuid4().hex
                            audit = '\n'.join(json.dumps({'partition':m.partition(),'offset':m.offset(),'batch':batch_id}) for m in messages)
                            ch(f'INSERT INTO {db}.attempts FORMAT JSONEachRow',audit)
                            ch(f'INSERT INTO {db}.outputs FORMAT JSONEachRow','\n'.join(json.dumps(r) for r in rows))
                            inserted_ms = time.time_ns()//1000000
                            # Probe actual keys/versions, rather than assuming insert acknowledgement means visible.
                            unique_rows=list({tuple(r[k] for k in KEYS)+(r['version'],):r for r in rows}.values())
                            for probe_start in range(0,len(unique_rows),100):
                                chunk=unique_rows[probe_start:probe_start+100]
                                def quoted(value):
                                    return "'"+str(value).replace("\\","\\\\").replace("'","\\'")+"'"
                                probes=','.join('('+','.join([quoted(r['metric']),quoted(r['dimension']),str(r['window_minutes']),str(r['window_end']),str(r['version'])])+')' for r in chunk)
                                visible=int(ch(f'SELECT count() FROM (SELECT DISTINCT metric,dimension,window_minutes,window_end,version FROM {db}.outputs FINAL WHERE (metric,dimension,window_minutes,window_end,version) IN ({probes}))'))
                                if visible!=len(chunk):
                                    raise RuntimeError('Query visibility probe missing keys')
                            visible_ms = time.time_ns()//1000000
                            for r in rows:
                                csv_writer.writerow({**{k:r[k] for k in ['metric','window_minutes','window_end','version','max_producer_ms','emit_ms']},'inserted_ms':inserted_ms,'query_visible_ms':visible_ms,'insert_latency_ms':inserted_ms-r['max_producer_ms'],'visible_latency_ms':visible_ms-r['max_producer_ms']})
                            latency.flush()
                        elif mode=='cold':
                            table.append(arrow)
                        break
                    except Exception:
                        if time.monotonic()-started>120:
                            raise
                        time.sleep(2)
                # Store a local audit of acknowledged rows as well as Kafka consumer commits.
                if writer is None:
                    writer = pq.ParquetWriter(directory/f'{mode}_physical.parquet',OUT_SCHEMA,compression='zstd')
                writer.write_table(arrow)
                consumer.commit(asynchronous=False,offsets=[TopicPartition(topic,p,max(m.offset() for m in messages if m.partition()==p)+1) for p in {m.partition() for m in messages}])
                batches.extend([(m.partition(),m.offset()) for m in messages])
            if finished.is_set():
                parts = consumer.assignment()
                if parts and all(max(0,p.offset)>=consumer.get_watermark_offsets(TopicPartition(topic,p.partition),timeout=5,cached=False)[1] for p in consumer.position(parts)):
                    break
        else:
            raise TimeoutError('Sink settle exceeded 30 minutes')
        if writer:
            writer.close()
        if latency:
            latency.close()
        evidence = {'mode':mode,'consumed_offsets':len(set(batches)),'physical_ack_rows':len(batches)}
        if table:
            evidence['snapshot_id']=table.current_snapshot().snapshot_id if table.current_snapshot() else None
        (directory/f'{mode}_sink.json').write_text(json.dumps(evidence,indent=2))
    except Exception as exc:
        error_list.append(f'{mode}: {type(exc).__name__}: {exc}')
    finally:
        consumer.close()


def export_hot(run_id,path):
    import io
    text = ch(f'SELECT * EXCEPT(inserted_at) FROM {namespace(run_id)}.outputs FINAL SETTINGS output_format_json_quote_64bit_integers=0 FORMAT JSONEachRow')
    rows = [json.loads(line) for line in io.StringIO(text) if line.strip()]
    pq.write_table(pa.Table.from_pylist(rows,schema=OUT_SCHEMA),path,compression='zstd')


def export_cold(run_id,path):
    from .prepare import connection,sqlstr
    table = catalog().load_table(f'{namespace(run_id)}.outputs')
    con = connection()
    con.register('ice',table.scan().to_arrow())
    keys=','.join(KEYS)
    con.execute(f'''COPY (SELECT * EXCLUDE(rn) FROM (SELECT *,row_number() OVER(PARTITION BY {keys}
+      ORDER BY version DESC,emit_ms DESC) rn FROM ice) WHERE rn=1) TO {sqlstr(path)} (FORMAT PARQUET)'''.replace('\n+','\n'))
    con.close()
