"""Independent batch SQL oracle for exactly the records and cutoff replayed.

Two exact methods compute the same sliding-window distinct counts:

* ``enumerate`` expands each observation into every window that contains it (simple, used for small fixtures);
* ``interval`` merges each member's covered window-end intervals (gaps and islands) and prefix-sums +1/-1
  boundaries. Its cost grows with distinct members and output rows, not members x overlapping windows, so it
  also runs on the complete dataset. Tests assert both methods produce identical results.
"""
import json
from pathlib import Path

from .prepare import connection, sqlstr

SLIDE = 900_000000
DEFAULT_METRIC_WINDOWS = {}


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


def metric_filter(minutes, metric_windows):
    """SQL predicate selecting metrics that are computed for this window size."""
    excluded = [m for m, sizes in (metric_windows or {}).items() if int(minutes) not in {int(s) for s in sizes}]
    if not excluded:
        return 'TRUE'
    return 'metric NOT IN (' + ','.join(sqlstr(m) for m in excluded) + ')'


def metric_windows_arg(metric_windows):
    """Flink argument form: media=15,60;media_article=15,60."""
    return ';'.join(f"{m}={','.join(str(int(s)) for s in sizes)}" for m, sizes in sorted((metric_windows or {}).items()))


NEWS_COLUMNS = '''0.0 open,0.0 high,0.0 low,0.0 AS "close",0.0 volume,0.0 buy_volume,0.0 sell_volume'''


def enumerate_sql(minutes, cutoff_us, metric_windows):
    size = int(minutes) * 60_000000
    return f'''SELECT metric,dimension,{int(minutes)}::BIGINT window_minutes,window_end,
        count(DISTINCT distinct_id)::BIGINT count,count(DISTINCT nullif(source,''))::BIGINT sources,{NEWS_COLUMNS}
      FROM atoms, LATERAL range(((event_us//{SLIDE})+1)*{SLIDE},
          ((event_us//{SLIDE})+1)*{SLIDE}+{size},{SLIDE}) t(window_end)
      WHERE window_end<={int(cutoff_us)} AND {metric_filter(minutes, metric_windows)}
      GROUP BY metric,dimension,window_end'''


def interval_sql(minutes, cutoff_us, metric_windows):
    panes = int(minutes) // 15
    return f'''WITH occ AS (
        SELECT DISTINCT metric,dimension,0 channel,distinct_id member,event_us//{SLIDE} pane FROM atoms
          WHERE {metric_filter(minutes, metric_windows)}
        UNION ALL
        SELECT DISTINCT metric,dimension,1,nullif(source,''),event_us//{SLIDE} FROM atoms
          WHERE nullif(source,'') IS NOT NULL AND {metric_filter(minutes, metric_windows)}),
      breaks AS (SELECT *,CASE WHEN pane-lag(pane) OVER w>{panes} THEN 1 ELSE 0 END brk FROM occ
        WINDOW w AS (PARTITION BY metric,dimension,channel,member ORDER BY pane)),
      islands AS (SELECT *,sum(brk) OVER (PARTITION BY metric,dimension,channel,member ORDER BY pane
        ROWS UNBOUNDED PRECEDING) island FROM breaks),
      runs AS (SELECT metric,dimension,channel,min(pane)+1 a,max(pane)+{panes} b FROM islands
        GROUP BY metric,dimension,channel,member,island),
      deltas AS (SELECT metric,dimension,channel,a pos,1 d FROM runs
        UNION ALL SELECT metric,dimension,channel,b+1,-1 FROM runs),
      merged AS (SELECT metric,dimension,channel,pos,sum(d) d FROM deltas GROUP BY ALL),
      running AS (SELECT metric,dimension,channel,pos,
          sum(d) OVER (PARTITION BY metric,dimension,channel ORDER BY pos ROWS UNBOUNDED PRECEDING) c,
          lead(pos) OVER (PARTITION BY metric,dimension,channel ORDER BY pos) nxt FROM merged),
      expanded AS (SELECT metric,dimension,channel,c,unnest(range(pos,nxt)) e FROM running WHERE c>0)
    SELECT metric,dimension,{int(minutes)}::BIGINT window_minutes,(e*{SLIDE})::BIGINT window_end,
      max(CASE WHEN channel=0 THEN c END)::BIGINT count,coalesce(max(CASE WHEN channel=1 THEN c END),0)::BIGINT sources,
      {NEWS_COLUMNS}
    FROM expanded WHERE e*{SLIDE}<={int(cutoff_us)} GROUP BY metric,dimension,e HAVING count>0'''


def oracle(replay_path, out, cutoff_us, windows=(15,60,1440), memory=None, metric_windows=None, method='interval'):
    con = connection(memory=memory)
    # Deterministic earliest observed record per source/id; conflicting payloads get a stable tie-break.
    con.execute(f'''CREATE TEMP TABLE records AS SELECT * EXCLUDE(rn) FROM (
      SELECT *, row_number() OVER(PARTITION BY kind,id ORDER BY available_us,event_us,seq) rn
      FROM {input_query(replay_path)} WHERE available_us <= {int(cutoff_us)}) WHERE rn=1''')
    con.execute(f'CREATE TEMP TABLE atoms AS SELECT metric,dimension,distinct_id,source,event_us FROM ({news_atoms_sql()})')
    build = interval_sql if method == 'interval' else enumerate_sql
    queries = [build(minutes, cutoff_us, metric_windows) for minutes in windows]
    queries.append(f'''SELECT 'market' metric,symbol dimension,1::BIGINT window_minutes,
          ((event_us//60000000)+1)*60000000 window_end,count(*)::BIGINT count,0::BIGINT sources,
          arg_min(price,(event_us,trade_id)) open,max(price) high,min(price) low,
          arg_max(price,(event_us,trade_id)) AS "close",sum(qty) volume,
          sum(CASE WHEN NOT maker THEN qty ELSE 0 END) buy_volume,
          sum(CASE WHEN maker THEN qty ELSE 0 END) sell_volume
        FROM records WHERE kind='trades' AND ((event_us//60000000)+1)*60000000<={int(cutoff_us)}
        GROUP BY symbol,window_end''')
    # One window length at a time, then a single file: the per-window GROUP BYs can spill, whereas one UNION ALL over
    # all windows held every branch's buffers at once (out of memory on a 2 GB runner with unsampled news).
    con.execute('SET preserve_insertion_order=false')
    parts = [f'{out}.w{i}.parquet' for i in range(len(queries))]
    for q, part in zip(queries, parts):
        con.execute(f"COPY ({q}) TO {sqlstr(part)} (FORMAT PARQUET,COMPRESSION ZSTD)")
    con.execute(f"COPY (SELECT * FROM read_parquet([{','.join(sqlstr(x) for x in parts)}],union_by_name=true)) TO {sqlstr(out)} (FORMAT PARQUET,COMPRESSION ZSTD)")
    for part in parts:
        Path(part).unlink()
    counts = dict(con.execute('SELECT kind,count(*) FROM records GROUP BY kind').fetchall())
    con.close()
    return counts


KEYS = ['metric','dimension','window_minutes','window_end']
VALUES = ['count','sources','open','high','low','close','volume','buy_volume','sell_volume']
DIGEST_LONG = ['keys','count','sources']
DIGEST_DOUBLE = ['open','close','volume']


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
    con.execute(f"CREATE TEMP TABLE diff AS {q}")
    con.execute(f"COPY (SELECT * FROM diff LIMIT 100000) TO {sqlstr(directory / 'oracle_diff.parquet')} (FORMAT PARQUET)")
    errors = con.execute('SELECT reason,count(*) FROM diff GROUP BY reason').fetchall()
    by_metric = con.execute('SELECT metric,window_minutes,reason,count(*) n FROM diff GROUP BY ALL ORDER BY n DESC LIMIT 50').fetchall()
    duplicate_keys = con.execute(f'SELECT count(*) FROM (SELECT {keys},count(*) n FROM observed GROUP BY ALL HAVING n>1)').fetchone()[0]
    verdict = {'status':'PASS' if not errors and not duplicate_keys else 'FAIL','method':'full key/value outer join',
               'differences':dict(errors),'differences_by_metric':[list(r) for r in by_metric],
               'duplicate_logical_keys':duplicate_keys,'relative_float_tolerance':tolerance,
               'expected_rows':con.execute('SELECT count(*) FROM expected').fetchone()[0],
               'observed_rows':con.execute('SELECT count(*) FROM observed').fetchone()[0]}
    (directory / 'verdict.json').write_text(json.dumps(verdict,indent=2))
    con.close()
    return verdict


def digest(path):
    """Per (metric, window) totals used to check runs whose full output is not exported."""
    con = connection()
    rows = con.execute(f'''SELECT metric,window_minutes,count(*) keys,sum(count) count,sum(sources) sources,
        sum(open) open,sum("close") "close",sum(volume) volume FROM {input_query(path)} GROUP BY ALL''').fetchall()
    con.close()
    return {f'{m}|{w}':dict(zip(DIGEST_LONG+DIGEST_DOUBLE,[int(k),int(c),int(s),float(o or 0),float(cl or 0),float(v or 0)]))
            for m,w,k,c,s,o,cl,v in rows}


def verify_digest(expected, observed, directory, tolerance=1e-6, name='digest_verdict.json'):
    """Compare digests; integer totals exactly, float sums with a relative tolerance."""
    differences = []
    for group in sorted(set(expected) | set(observed)):
        e, o = expected.get(group), observed.get(group)
        if e is None or o is None:
            differences.append({'group':group,'reason':'missing' if o is None else 'extra'})
            continue
        for field in DIGEST_LONG:
            if int(e[field]) != int(o.get(field,0)):
                differences.append({'group':group,'field':field,'expected':e[field],'observed':o.get(field)})
        for field in DIGEST_DOUBLE:
            if abs(e[field]-o.get(field,0.)) > tolerance*max(1.,abs(e[field])):
                differences.append({'group':group,'field':field,'expected':e[field],'observed':o.get(field)})
    verdict = {'status':'PASS' if not differences else 'FAIL','method':'per-metric/window digest (keys, sums)',
               'groups':len(expected),'differences':differences[:200],'difference_count':len(differences),
               'scope':'Digest equality detects missing/extra/double-counted rows in aggregate; it is weaker than the full key diff'}
    Path(directory, name).write_text(json.dumps(verdict,indent=2))
    return verdict
