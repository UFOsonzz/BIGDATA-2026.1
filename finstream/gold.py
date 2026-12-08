"""Gold layer for one verified run: curated serving tables built from the logical hot output.

Tables (Iceberg ``gold.<table>`` with a run_id column, and ClickHouse ``bench_<run>.<table>``):
* topic_bursts          every theme x complete window: share, cumulative causal baseline, burst score, ranked flag
* country_concentration per window: number of countries, total events and Herfindahl-Hirschman index
* news_activity         per metric x window: distinct keys and total count
* market_bars           per symbol x minute: OHLCV and buy/sell volume
The computation is DuckDB over the exported logical output; nothing depends on the length of the dataset.
"""
import json
import os
from pathlib import Path
import time

import pyarrow.parquet as pq
import requests

from .burst import topic_bursts_sql
from .prepare import connection, sqlstr
from .services import catalog, ch, namespace

ORDER = {'topic_bursts':('window_minutes','topic','window_end'),'country_concentration':('window_minutes','window_end'),
         'news_activity':('metric','window_minutes','window_end'),'market_bars':('symbol','window_end')}


def queries(outputs, start_us):
    return {
        'topic_bursts': topic_bursts_sql(outputs, start_us),
        'country_concentration': f'''SELECT window_minutes,window_end,count(*) countries,sum(count) events,
            sum(pow(count/total,2)) hhi FROM (SELECT *,sum(count) OVER(PARTITION BY window_minutes,window_end) total
            FROM {outputs} WHERE metric='country') GROUP BY window_minutes,window_end''',
        'news_activity': f'''SELECT metric,window_minutes,window_end,count(*) keys,sum(count) total_count
            FROM {outputs} WHERE metric<>'market' GROUP BY metric,window_minutes,window_end''',
        'market_bars': f'''SELECT dimension symbol,window_end,open,high,low,close,volume,buy_volume,sell_volume,count trades
            FROM {outputs} WHERE metric='market' ''',
    }


def _ch_type(field):
    import pyarrow as pa
    t = field.type
    base = ('Int64' if pa.types.is_integer(t) else 'Float64' if pa.types.is_floating(t) else 'Bool' if pa.types.is_boolean(t)
            else 'String')
    return base


def _load_clickhouse(db, table, path):
    schema = pq.read_schema(path)
    keys = ORDER[table]
    columns = ','.join(f'`{f.name}` {_ch_type(f) if f.name in keys else "Nullable("+_ch_type(f)+")"}' for f in schema)
    ch(f'DROP TABLE IF EXISTS {db}.{table}')
    ch(f'CREATE TABLE {db}.{table} ({columns}) ENGINE=ReplacingMergeTree ORDER BY ({",".join(keys)})')
    with open(path,'rb') as data:
        response = requests.post(os.getenv('CLICKHOUSE_URL','http://localhost:8123'),
                                 params={'query':f'INSERT INTO {db}.{table} FORMAT Parquet'},data=data,
                                 auth=('finstream',os.environ['CLICKHOUSE_PASSWORD']),timeout=3600)
    if not response.ok:
        raise RuntimeError(f'ClickHouse gold load {table}: {response.text[:2000]}')
    return int(ch(f'SELECT count() FROM {db}.{table} FINAL').strip())


def _load_iceberg(run_id, table, path):
    import pyarrow as pa
    from pyiceberg.expressions import EqualTo
    cat = catalog()
    cat.create_namespace_if_not_exists('gold')
    reader = pq.ParquetFile(path)
    schema = reader.schema_arrow.insert(0, pa.field('run_id', pa.string()))
    target = cat.create_table_if_not_exists(f'gold.{table}', schema=schema)
    target.delete(EqualTo('run_id', run_id))
    for batch in reader.iter_batches(1_000_000):
        frame = pa.Table.from_batches([batch])
        frame = frame.add_column(0, 'run_id', pa.array([run_id]*frame.num_rows, pa.string()))
        target.append(frame.cast(target.schema().as_arrow()))
    return sum(t.file.record_count for t in cat.load_table(f'gold.{table}').scan(row_filter=EqualTo('run_id',run_id)).plan_files())


def build_gold(run_id, results='results', iceberg=True):
    runs = sorted(Path(results).glob(f'suite_*/{run_id}/summary.json'))
    if not runs:
        raise RuntimeError(f'Run {run_id} not found under {results}')
    directory = runs[-1].parent
    summary = json.loads(runs[-1].read_text())
    if summary.get('status') != 'PASS':
        raise RuntimeError(f'Run {run_id} is {summary.get("status")}; Gold is built only from verified runs')
    slice_info = json.loads((directory/'manifest.json').read_text())['slice']
    hot = directory/'hot.parquet'
    if not hot.exists():
        from .sinks import export_hot
        export_hot(run_id, hot)
    gold = directory/'gold'
    gold.mkdir(exist_ok=True)
    con = connection()
    source = f'read_parquet({sqlstr(hot)})'
    report = {'run_id':run_id,'baseline_start_us':slice_info['start_us'],'tables':{}}
    db = namespace(run_id)
    for table, sql in queries(source, slice_info['start_us']).items():
        started = time.monotonic()
        path = gold/f'{table}.parquet'
        con.execute(f'COPY ({sql}) TO {sqlstr(path)} (FORMAT PARQUET, COMPRESSION ZSTD)')
        rows = con.execute(f'SELECT count(*) FROM read_parquet({sqlstr(path)})').fetchone()[0]
        entry = {'rows':rows,'clickhouse_rows':_load_clickhouse(db, table, path)}
        if iceberg:
            entry['iceberg_rows'] = _load_iceberg(run_id, table, path)
        entry['status'] = 'PASS' if entry['clickhouse_rows']==rows and entry.get('iceberg_rows',rows)==rows else 'FAIL'
        entry['seconds'] = time.monotonic()-started
        report['tables'][table] = entry
    con.close()
    report['status'] = 'PASS' if all(t['status']=='PASS' for t in report['tables'].values()) else 'FAIL'
    (directory/'gold_report.json').write_text(json.dumps(report, indent=2))
    return report


def drop_gold(run_id):
    from pyiceberg.exceptions import NoSuchTableError
    from pyiceberg.expressions import EqualTo
    cat = catalog()
    for table in ORDER:
        try:
            cat.load_table(f'gold.{table}').delete(EqualTo('run_id', run_id))
        except NoSuchTableError:
            pass
