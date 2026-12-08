"""Freeze online feature/signal/outcome records after bounded completion."""
import json
from pathlib import Path
import pyarrow as pa
import pyarrow.parquet as pq

from .services import ch,namespace,catalog


def export_research(topic,directory,run_id,mode):
    from .latency import drain_topic
    directory=Path(directory)
    records=[json.loads(v) for v in drain_topic(topic,timeout_s=900)]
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
