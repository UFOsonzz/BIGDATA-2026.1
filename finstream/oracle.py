"""Independent batch SQL oracle for exactly the records and cutoff replayed."""
import json
from pathlib import Path

from .prepare import connection, sqlstr

SLIDE = 900_000000


def input_query(path):
    return f'read_parquet({sqlstr(path)})'


def news_atoms_sql(records='records'):
    return f"""
    SELECT id, event_us, available_us, producer_ms, source, tone, 'country' metric, country dimension, id distinct_id
      FROM {records} WHERE kind='export'
    UNION ALL SELECT id,event_us,available_us,producer_ms,source,tone,'category',category,id FROM {records} WHERE kind='export'
    UNION ALL SELECT id,event_us,available_us,producer_ms,source,tone,'actor',lower(trim(entity)),id
      FROM {records}, unnest(string_split(entities,';')) u(entity) WHERE kind='export' AND trim(entity)<>''
    UNION ALL SELECT id,event_us,available_us,producer_ms,source,tone,'geo',
      CASE WHEN lat IS NULL OR lon IS NULL THEN 'MISSING' ELSE concat(floor(lat/5)*5,',',floor(lon/5)*5) END,id
      FROM {records} WHERE kind='export'
    UNION ALL SELECT id,event_us,available_us,producer_ms,source,tone,'mentions','ALL',id FROM {records} WHERE kind='mentions'
    UNION ALL SELECT id,event_us,available_us,producer_ms,source,tone,'media',event_id,id FROM {records} WHERE kind='mentions'
    UNION ALL SELECT id,event_us,available_us,producer_ms,source,tone,'media_article',event_id,document FROM {records} WHERE kind='mentions'
    UNION ALL SELECT id,event_us,available_us,producer_ms,source,tone,'articles','ALL',document FROM {records} WHERE kind='gkg'
    UNION ALL SELECT id,event_us,available_us,producer_ms,source,tone,'theme',trim(theme),document
      FROM {records}, unnest(string_split(themes,';')) u(theme) WHERE kind='gkg' AND trim(theme)<>''
    UNION ALL SELECT id,event_us,available_us,producer_ms,source,tone,'entity',lower(trim(entity)),document
      FROM {records}, unnest(string_split(entities,';')) u(entity) WHERE kind='gkg' AND trim(entity)<>''
    """


def oracle(replay_path, out, cutoff_us, windows=(15,60,1440), memory='2GB'):
    con = connection(memory=memory)
    # Deterministic earliest observed record per source/id; conflicting payloads get a stable tie-break.
    con.execute(f'''CREATE TEMP TABLE records AS SELECT * EXCLUDE(rn) FROM (
      SELECT *, row_number() OVER(PARTITION BY kind,id ORDER BY available_us,event_us,seq) rn
      FROM {input_query(replay_path)} WHERE available_us <= {int(cutoff_us)}) WHERE rn=1''')
    con.execute(f'CREATE TEMP VIEW atoms AS {news_atoms_sql()}')
    queries = []
    for minutes in windows:
        size = minutes * 60_000000
        # Enumerate all sliding windows containing the observation. Windows after cutoff are excluded.
        queries.append(f'''SELECT metric,dimension,{minutes}::BIGINT window_minutes,window_end,
            count(DISTINCT distinct_id)::BIGINT count,count(DISTINCT nullif(source,''))::BIGINT sources,
            0.0 open,0.0 high,0.0 low,0.0 AS "close",0.0 volume,0.0 buy_volume,0.0 sell_volume
          FROM atoms, LATERAL range(((event_us//{SLIDE})+1)*{SLIDE},
              ((event_us//{SLIDE})+1)*{SLIDE}+{size},{SLIDE}) t(window_end)
          WHERE window_end<={int(cutoff_us)} GROUP BY metric,dimension,window_end''')
    queries.append(f'''SELECT 'market' metric,symbol dimension,1::BIGINT window_minutes,
          ((event_us//60000000)+1)*60000000 window_end,count(*)::BIGINT count,0::BIGINT sources,
          arg_min(price,(event_us,trade_id)) open,max(price) high,min(price) low,
          arg_max(price,(event_us,trade_id)) AS "close",sum(qty) volume,
          sum(CASE WHEN NOT maker THEN qty ELSE 0 END) buy_volume,
          sum(CASE WHEN maker THEN qty ELSE 0 END) sell_volume
        FROM records WHERE kind='trades' AND ((event_us//60000000)+1)*60000000<={int(cutoff_us)}
        GROUP BY symbol,window_end''')
    con.execute(f"COPY ({' UNION ALL '.join(queries)}) TO {sqlstr(out)} (FORMAT PARQUET,COMPRESSION ZSTD)")
    counts = dict(con.execute('SELECT kind,count(*) FROM records GROUP BY kind').fetchall())
    con.close()
    return counts


KEYS = ['metric','dimension','window_minutes','window_end']
VALUES = ['count','sources','open','high','low','close','volume','buy_volume','sell_volume']


def verify(expected, observed, directory, tolerance=1e-8):
    directory = Path(directory)
    con = connection()
    con.execute(f'CREATE VIEW expected AS SELECT * FROM {input_query(expected)}')
    con.execute(f'CREATE VIEW observed AS SELECT * FROM {input_query(observed)}')
    keys = ','.join(KEYS)
    mismatch = ' OR '.join((f'e.{v}<>o.{v}' if v in ('count','sources') else f'abs(e.{v}-o.{v})>{tolerance}*greatest(1,abs(e.{v}))') + f' OR e.{v} IS NULL OR o.{v} IS NULL' for v in VALUES)
    q = f'''SELECT coalesce(e.metric,o.metric) metric,coalesce(e.dimension,o.dimension) dimension,
      coalesce(e.window_minutes,o.window_minutes) window_minutes,coalesce(e.window_end,o.window_end) window_end,
      CASE WHEN e.metric IS NULL THEN 'extra' WHEN o.metric IS NULL THEN 'missing' ELSE 'value' END reason,
      to_json(e) expected,to_json(o) observed
      FROM expected e FULL OUTER JOIN observed o USING({keys})
      WHERE e.metric IS NULL OR o.metric IS NULL OR {mismatch}'''
    con.execute(f"COPY ({q}) TO {sqlstr(directory / 'oracle_diff.parquet')} (FORMAT PARQUET)")
    errors = con.execute(f'SELECT reason,count(*) FROM ({q}) GROUP BY reason').fetchall()
    duplicate_keys = con.execute(f'SELECT count(*) FROM (SELECT {keys},count(*) n FROM observed GROUP BY ALL HAVING n>1)').fetchone()[0]
    verdict = {'status':'PASS' if not errors and not duplicate_keys else 'FAIL','differences':dict(errors),
               'duplicate_logical_keys':duplicate_keys,'relative_float_tolerance':tolerance,
               'expected_rows':con.execute('SELECT count(*) FROM expected').fetchone()[0],
               'observed_rows':con.execute('SELECT count(*) FROM observed').fetchone()[0]}
    (directory / 'verdict.json').write_text(json.dumps(verdict,indent=2))
    con.close()
    return verdict
