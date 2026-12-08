"""Freeze online feature/signal/outcome records after bounded completion."""
import json
import os
import time

from confluent_kafka import Consumer,TopicPartition
import pyarrow as pa
import pyarrow.parquet as pq

from .services import ch,namespace,catalog


def export_research(topic,directory,run_id,mode):
    c=Consumer({'bootstrap.servers':os.getenv('KAFKA_BOOTSTRAP','127.0.0.1:19092'),'group.id':topic+'_export',
                'broker.address.family':'v4','enable.auto.commit':False,'auto.offset.reset':'earliest'})
    parts=c.list_topics(topic,timeout=30).topics[topic].partitions
    bounds={p:c.get_watermark_offsets(TopicPartition(topic,p),timeout=10)[1] for p in parts}
    c.assign([TopicPartition(topic,p,0) for p in parts]);seen={p:0 for p in parts}
    records=[]
    deadline=time.monotonic()+180
    while any(seen[p]<bounds[p] for p in bounds):
        if time.monotonic()>deadline:
            raise TimeoutError('Online research output did not drain')
        m=c.poll(1)
        if m is None:
            continue
        if m.error():
            raise RuntimeError(str(m.error()))
        if m.offset()<bounds[m.partition()]:
            records.append(json.loads(m.value()))
        seen[m.partition()]=m.offset()+1
    c.close()
    logical={}
    for record in records:
        key=(record['kind'],record['symbol'],record['decision_us'],record.get('horizon_minutes',0),record['model_version'])
        logical[key]=record
    schema=pa.schema([('kind',pa.string()),('symbol',pa.string()),('decision_us',pa.int64()),('horizon_minutes',pa.int64()),('model_version',pa.string()),('payload',pa.string())])
    rows=[{'kind':r['kind'],'symbol':r['symbol'],'decision_us':r['decision_us'],
           'horizon_minutes':r.get('horizon_minutes',0),'model_version':r['model_version'],
           'payload':json.dumps(r,sort_keys=True)} for r in logical.values()]
    arrow=pa.Table.from_pylist(rows,schema=schema)
    pq.write_table(arrow,directory/'online_research.parquet',compression='zstd')
    (directory/'online_research.json').write_text(json.dumps(list(logical.values()),indent=2))
    if mode in ('clickhouse','full'):
        db=namespace(run_id)
        ch(f'''CREATE TABLE IF NOT EXISTS {db}.research (kind String,symbol String,decision_us Int64,
             horizon_minutes Int64,model_version String,payload String) ENGINE=ReplacingMergeTree
             ORDER BY (kind,symbol,decision_us,horizon_minutes,model_version)''')
        if rows:
            ch(f'INSERT INTO {db}.research FORMAT JSONEachRow','\n'.join(json.dumps(r) for r in rows))
    if mode=='full':
        cat=catalog()
        cat.create_namespace_if_not_exists(namespace(run_id))
        table=cat.create_table_if_not_exists(f'{namespace(run_id)}.research',schema=schema)
        if rows:
            table.append(arrow)
