"""Freeze online feature/signal/outcome records after bounded completion."""
import json
from pathlib import Path
import pyarrow as pa
import pyarrow.parquet as pq

from .services import ch,namespace,catalog


def row(record):
    return {'kind':record['kind'],'symbol':record['symbol'],'decision_us':record['decision_us'],
            'horizon_minutes':record.get('horizon_minutes',0),'model_version':record['model_version'],
            'payload':json.dumps(record,sort_keys=True)}


def create_table(db):
    ch(f'''CREATE TABLE IF NOT EXISTS {db}.research (kind String,symbol String,decision_us Int64,
         horizon_minutes Int64,model_version String,payload String) ENGINE=ReplacingMergeTree
         ORDER BY (kind,symbol,decision_us,horizon_minutes,model_version)''')


def mirror_research(topic,run_id,stop):
    """Copy online signals and outcomes into ClickHouse while the run is in progress, so dashboards show them live.

    export_research inserts the same keys again at the end; ReplacingMergeTree read with FINAL keeps one row per key.
    """
    import os
    from confluent_kafka import Consumer
    db=namespace(run_id)
    try:
        ch(f'CREATE DATABASE IF NOT EXISTS {db}'); create_table(db)
        c=Consumer({'bootstrap.servers':os.getenv('KAFKA_BOOTSTRAP','127.0.0.1:19092'),'group.id':topic+'_live',
                    'broker.address.family':'v4','enable.auto.commit':False,'auto.offset.reset':'earliest'})
        c.subscribe([topic])
        try:
            while not stop.is_set():
                rows=[row(json.loads(m.value())) for m in c.consume(num_messages=1000,timeout=1) if not m.error()]
                if rows:
                    ch(f'INSERT INTO {db}.research FORMAT JSONEachRow','\n'.join(json.dumps(r) for r in rows))
        finally:
            c.close()
    except Exception as e:   # a display aid only: the verified export at the end does not depend on it
        print('research mirror stopped: '+str(e),flush=True)


def export_research(topic,directory,run_id,mode):
    from .latency import drain_topic
    directory=Path(directory)
    records=[json.loads(v) for v in drain_topic(topic,timeout_s=900)]
    logical={}
    for record in records:
        key=(record['kind'],record['symbol'],record['decision_us'],record.get('horizon_minutes',0),record['model_version'])
        logical[key]=record
    schema=pa.schema([('kind',pa.string()),('symbol',pa.string()),('decision_us',pa.int64()),('horizon_minutes',pa.int64()),('model_version',pa.string()),('payload',pa.string())])
    rows=[row(r) for r in logical.values()]
    arrow=pa.Table.from_pylist(rows,schema=schema)
    pq.write_table(arrow,directory/'online_research.parquet',compression='zstd')
    (directory/'online_research.json').write_text(json.dumps(list(logical.values()),indent=2))
    if mode in ('clickhouse','full'):
        db=namespace(run_id)
        create_table(db)
        if rows:
            ch(f'INSERT INTO {db}.research FORMAT JSONEachRow','\n'.join(json.dumps(r) for r in rows))
    if mode=='full':
        cat=catalog()
        cat.create_namespace_if_not_exists(namespace(run_id))
        table=cat.create_table_if_not_exists(f'{namespace(run_id)}.research',schema=schema)
        if rows:
            table.append(arrow)
