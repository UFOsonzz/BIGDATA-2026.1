"""Bounded-memory CSV -> typed Parquet. Raw data remains immutable."""
import datetime as dt
import json
from pathlib import Path
import time

import duckdb


def sqlstr(s):
    return "'" + str(s).replace("'", "''") + "'"


def connection(database=':memory:', memory=None, threads=None, ordered=False):
    """DuckDB with explicit limits. FINSTREAM_DUCKDB_MEMORY/THREADS/TEMP size it for the runner node."""
    import os
    memory = memory or os.getenv('FINSTREAM_DUCKDB_MEMORY', '2GB')
    threads = threads or int(os.getenv('FINSTREAM_DUCKDB_THREADS', '2'))
    con = duckdb.connect(str(database))
    con.execute(f"SET memory_limit={sqlstr(memory)}")
    con.execute(f'SET threads={int(threads)}')
    if os.getenv('FINSTREAM_DUCKDB_TEMP'):
        con.execute(f"SET temp_directory={sqlstr(os.environ['FINSTREAM_DUCKDB_TEMP'])}")
    con.execute(f"SET preserve_insertion_order={'true' if ordered else 'false'}")
    return con


def projection(spec):
    kind = spec['kind']
    slot_us = int(dt.datetime.strptime(spec.get('slot', '19700101000000'), '%Y%m%d%H%M%S')
                  .replace(tzinfo=dt.timezone.utc).timestamp() * 1e6)
    # UTC file-observation time is the news clock; original DATEADDED/DATE retained separately.
    d = dict(id="''", kind=sqlstr(kind), event_us=str(slot_us), available_us=str(slot_us + 900_000000),
             country="'UNKNOWN'", category="''", document="''", event_id="''", source="''",
             themes="''", entities="''", tone='0.0', symbol="''", price='0.0', qty='0.0',
             maker='false', trade_id='0::BIGINT', lat='NULL::DOUBLE', lon='NULL::DOUBLE', original_time="''")
    if kind == 'export':
        d.update(id='c0', event_id='c0', country="coalesce(nullif(c53,''),'UNKNOWN')", category='c28',
                 document='c60', source="regexp_extract(c60, '^https?://([^/]+)',1)",
                 entities="concat_ws(';',nullif(c6,''),nullif(c16,''))", tone='try_cast(c34 AS DOUBLE)',
                 lat='try_cast(c56 AS DOUBLE)', lon='try_cast(c57 AS DOUBLE)', original_time='c59')
    elif kind == 'mentions':
        d.update(id="concat_ws('|',c0,c2,c5,c6)", event_id='c0', document='c5', source='c4',
                 tone='try_cast(c13 AS DOUBLE)', original_time='c2')
    elif kind == 'gkg':
        d.update(id='c0', document='c4', source='c3', themes="coalesce(c7,'')",
                 entities="coalesce(c13,'')", tone="try_cast(split_part(c15,',',1) AS DOUBLE)", original_time='c1')
    elif kind == 'trades':
        d.update(id=f"{sqlstr(spec['symbol'] + '|')} || c0", symbol=sqlstr(spec['symbol']),
                 event_us='try_cast(c4 AS BIGINT)', available_us='try_cast(c4 AS BIGINT)',
                 price='try_cast(c1 AS DOUBLE)', qty='try_cast(c2 AS DOUBLE)',
                 maker='try_cast(c5 AS BOOLEAN)', trade_id='try_cast(c0 AS BIGINT)', original_time='c4')
    strings = {'kind','country','category','document','event_id','source','themes','entities','symbol','original_time'}
    parts = []
    for name, expr in d.items():
        if name in strings:
            expr = f"coalesce({expr},'')"
        parts.append(f'{expr} AS {name}')
    return ', '.join(parts)


def prepare(root='data', limit_files=0, memory=None, threads=None):
    root = Path(root)
    manifest = json.loads((root / 'manifest.json').read_text())
    con = connection(memory=memory, threads=threads)
    report = []
    for idx, spec in enumerate(manifest['files']):
        if limit_files and idx >= limit_files:
            break
        dest = root / 'silver' / spec['kind'] / (Path(spec['extracted_path']).stem + '.parquet')
        dest.parent.mkdir(parents=True, exist_ok=True)
        if dest.exists():
            continue
        started = time.monotonic()
        ncols = {'export': 61, 'mentions': 16, 'gkg': 27, 'trades': 7}[spec['kind']]
        cols = '{' + ','.join(f"'c{i}':'VARCHAR'" for i in range(ncols)) + '}'
        delimiter = ',' if spec['kind'] == 'trades' else '\\t'
        path = root / spec['extracted_path']
        raw = (f"read_csv({sqlstr(path)},auto_detect=false,header=false,delim='{delimiter}',quote='',escape='',"
               f"columns={cols},null_padding=false,strict_mode=true,ignore_errors=true,"
               "store_rejects=true,rejects_limit=0,max_line_size=16777216)")
        con.execute(f'CREATE OR REPLACE TEMP TABLE projected AS SELECT {projection(spec)} FROM {raw}')
        valid = "id IS NOT NULL AND id<>'' AND event_us IS NOT NULL AND available_us IS NOT NULL"
        if spec['kind'] == 'trades':
            start = int(dt.datetime.fromisoformat(spec['day']).replace(tzinfo=dt.timezone.utc).timestamp() * 1e6)
            valid += f' AND event_us>={start} AND event_us<{start+86400_000000} AND price>0 AND qty>=0 AND trade_id IS NOT NULL'
        count = con.execute(f'SELECT count(*) FROM projected WHERE {valid}').fetchone()[0]
        con.execute(f"COPY (SELECT * FROM projected WHERE {valid}) TO {sqlstr(str(dest)+'.part')} (FORMAT PARQUET,COMPRESSION ZSTD)")
        Path(str(dest)+'.part').replace(dest)
        dlq = root / 'dlq' / (dest.stem + '.json')
        dlq.parent.mkdir(exist_ok=True)
        invalid = con.execute(f'SELECT * FROM projected WHERE NOT coalesce({valid},false)').fetchall()
        rejects = con.execute('SELECT * FROM reject_errors').fetchall()
        dlq.write_text(json.dumps({'source':spec['path'], 'invalid':invalid, 'csv_rejects':rejects},default=str))
        row = {'file':spec['path'], 'raw_rows':spec['rows'], 'valid_rows':count,
               'excluded_rows':spec['rows']-count, 'seconds':time.monotonic()-started}
        if row['excluded_rows'] != len(invalid) + len(rejects):
            # CSV diagnostics may contain multiple reasons for one bad line; preserve every diagnostic.
            row['reject_diagnostics'] = len(rejects)
        report.append(row)
        with (root / 'prepare.jsonl').open('a') as f:
            f.write(json.dumps(row)+'\n')
        if idx % 50 == 0 or spec['kind']=='trades':
            print(json.dumps(row),flush=True)
        con.execute('DROP TABLE projected')
        con.execute('DROP TABLE IF EXISTS reject_errors')
        con.execute('DROP TABLE IF EXISTS reject_scans')
    summary = {'dataset_hash':manifest['manifest_sha256'],'files':len(list((root/'silver').glob('*/*.parquet'))),
               'expected_files':len(manifest['files'])}
    if not limit_files:
        if summary['files'] != summary['expected_files']:
            raise RuntimeError('Incomplete normalized dataset')
        counts = con.execute(f"SELECT count(*) FROM read_parquet({sqlstr(root/'silver/*/*.parquet')},union_by_name=true)").fetchone()[0]
        summary['valid_rows'] = counts
        summary['raw_rows'] = sum(r['rows'] for r in manifest['files'])
        summary['excluded_rows'] = summary['raw_rows'] - counts
        (root/'silver_manifest.json').write_text(json.dumps(summary,indent=2))
    con.close()
    return report


def register(con, root='data'):
    for kind in ('export','mentions','gkg','trades'):
        glob = str(Path(root) / 'silver' / kind / '*.parquet')
        con.execute(f"CREATE OR REPLACE VIEW {kind} AS SELECT * FROM read_parquet({sqlstr(glob)},union_by_name=true)")
