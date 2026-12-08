"""Burst detection relative to a cumulative causal baseline (proposal section 4.1).

For theme c and completed window t of length L:
    q(c,t)   = N(c,t) / max(1, N(all,t))          distinct articles, share of all distinct articles
    history  = every complete window of length L ending in [start + L, t), sliding 15 minutes, from the start of
               the replayed data (no fixed look-back period); windows where c is absent contribute q = 0
    Burst    = (q - mean(history)) / (std(history) + eps),  lift = q / (mean + eps)
The current window is scored before it joins the baseline. A topic is ranked only if the baseline has at least
MIN_HISTORY windows and the current window has >= MIN_COUNT articles from >= MIN_SOURCES sources; otherwise the
answer is ``baseline_not_ready`` (no history is invented).
"""
import json
from pathlib import Path

from .prepare import connection, sqlstr

SLIDE_US = 900_000000
MIN_HISTORY = 8
MIN_COUNT = 10
MIN_SOURCES = 3
EPS = 1e-6
WINDOWS = (15, 60, 1440)


def history_windows(t_star, start_us, window):
    first_complete = start_us + window*60_000000
    if t_star is None or t_star < first_complete:
        return first_complete, 0
    return first_complete, (t_star-first_complete)//SLIDE_US


def _shape(status, window, t_star, n, rows, start_us):
    return {'status':status,'window_minutes':window,'window_end':t_star,'history_windows':n,
            'min_history_windows':MIN_HISTORY,'min_count':MIN_COUNT,'min_sources':MIN_SOURCES,'baseline_start_us':start_us,
            'baseline':'cumulative causal: all complete prior windows of the same length since the replay start',
            'rows':rows}


def top_emerging_clickhouse(db, window, as_of, k, start_us, cutoff_us):
    """Serving implementation over the hot ClickHouse view (used by the API and dashboard)."""
    from .services import ch
    def query(sql):
        return json.loads(ch(sql+' SETTINGS output_format_json_quote_64bit_integers=0 FORMAT JSON'))['data']
    limit = min(int(as_of), int(cutoff_us))
    latest = query(f"SELECT max(window_end) t, argMax(count,window_end) total FROM {db}.outputs FINAL "
                   f"WHERE metric='articles' AND window_minutes={int(window)} AND window_end<={limit}")
    t_star = latest[0]['t'] if latest and latest[0]['t'] else None
    first, n = history_windows(t_star, start_us, window)
    if t_star is None or n < MIN_HISTORY:
        return _shape('baseline_not_ready', window, t_star, n, [], start_us)
    total = max(1, int(latest[0]['total']))
    rows = query(f'''SELECT c.dimension topic,c.count count,c.sources sources,c.count/{total} AS share,
        h.s1/{n} historical_mean,sqrt(greatest(h.s2/{n}-pow(h.s1/{n},2),0)) historical_std,
        (share-historical_mean)/(historical_std+{EPS}) score,share/(historical_mean+{EPS}) lift
      FROM (SELECT dimension,count,sources FROM {db}.outputs FINAL WHERE metric='theme' AND window_minutes={int(window)}
            AND window_end={t_star} AND count>={MIN_COUNT} AND sources>={MIN_SOURCES}) c
      LEFT JOIN (SELECT o.dimension dimension,sum(o.count/a.count) s1,sum(pow(o.count/a.count,2)) s2
        FROM (SELECT dimension,window_end,count FROM {db}.outputs FINAL WHERE metric='theme' AND window_minutes={int(window)}
              AND window_end>={first} AND window_end<{t_star}) o
        INNER JOIN (SELECT window_end,count FROM {db}.outputs FINAL WHERE metric='articles' AND window_minutes={int(window)}
              AND window_end>={first} AND window_end<{t_star}) a ON o.window_end=a.window_end
        GROUP BY o.dimension) h ON h.dimension=c.dimension
      ORDER BY score DESC, topic ASC LIMIT {int(k)}''')
    return _shape('ok', window, t_star, n, rows, start_us)


def top_emerging_duckdb(outputs_parquet, window, as_of, k, start_us, cutoff_us):
    """Independent batch implementation: explicit zero-filled window grid, population mean/std."""
    con = connection()
    src = f'read_parquet({sqlstr(outputs_parquet)})'
    limit = min(int(as_of), int(cutoff_us))
    t_star, total = con.execute(f"SELECT max(window_end), arg_max(count,window_end) FROM {src} WHERE metric='articles' "
                                f"AND window_minutes={int(window)} AND window_end<={limit}").fetchone()
    first, n = history_windows(t_star, start_us, window)
    if t_star is None or n < MIN_HISTORY:
        con.close()
        return _shape('baseline_not_ready', window, t_star, n, [], start_us)
    rows = con.execute(f'''WITH cur AS (SELECT dimension,count,sources FROM {src} WHERE metric='theme' AND window_minutes={int(window)}
          AND window_end={t_star} AND count>={MIN_COUNT} AND sources>={MIN_SOURCES}),
        grid AS (SELECT unnest(range({first},{t_star},{SLIDE_US})) window_end),
        totals AS (SELECT window_end,count total FROM {src} WHERE metric='articles' AND window_minutes={int(window)}),
        themes AS (SELECT dimension,window_end,count FROM {src} WHERE metric='theme' AND window_minutes={int(window)}),
        filled AS (SELECT c.dimension,g.window_end,coalesce(t.count,0)/greatest(1,coalesce(a.total,0)) AS share
          FROM cur c CROSS JOIN grid g LEFT JOIN themes t ON t.dimension=c.dimension AND t.window_end=g.window_end
          LEFT JOIN totals a ON a.window_end=g.window_end),
        stats AS (SELECT dimension,avg(share) m,stddev_pop(share) s,count(*) n FROM filled GROUP BY dimension)
      SELECT c.dimension,c.count,c.sources,c.count/greatest(1,{int(total)}) AS share,st.m,st.s,
        (share-st.m)/(st.s+{EPS}) score,share/(st.m+{EPS}) lift,st.n
      FROM cur c JOIN stats st USING(dimension) ORDER BY score DESC,c.dimension LIMIT {int(k)}''').fetchall()
    con.close()
    names = ['topic','count','sources','share','historical_mean','historical_std','score','lift','n']
    return _shape('ok', window, t_star, n, [dict(zip(names,r)) for r in rows], start_us)


def compare(served, expected, tolerance=1e-6):
    """Rankings agree if statuses and windows match and scores agree; equal-score ties may swap order."""
    problems = []
    for field in ('status','window_end','history_windows'):
        if served.get(field) != expected.get(field):
            problems.append({'field':field,'served':served.get(field),'expected':expected.get(field)})
    exp = {r['topic']:r for r in expected['rows']}
    srv = {r['topic']:r for r in served['rows']}
    kth = min((r['score'] for r in expected['rows']), default=None)
    for topic in set(exp) ^ set(srv):
        row = exp.get(topic) or srv.get(topic)
        if kth is None or abs(row['score']-kth) > tolerance*max(1,abs(kth)):
            problems.append({'topic':topic,'reason':'rank membership'})
    for topic in set(exp) & set(srv):
        for field in ('count','sources','share','historical_mean','historical_std','score'):
            e, s = float(exp[topic][field] or 0), float(srv[topic][field] or 0)
            if abs(e-s) > tolerance*max(1,abs(e)):
                problems.append({'topic':topic,'field':field,'served':s,'expected':e})
    return problems


def verify_emerging(db, outputs_parquet, directory, start_us, cutoff_us, windows=WINDOWS, k=10, points=4):
    """Compare the served Top-K with the batch implementation at several as-of times on the same snapshot."""
    con = connection()
    ends = [r[0] for r in con.execute(f"SELECT DISTINCT window_end FROM read_parquet({sqlstr(outputs_parquet)}) "
                                      f"WHERE metric='articles' ORDER BY 1").fetchall()]
    con.close()
    checks, failures = [], 0
    if ends:
        step = max(1, len(ends)//points)
        as_of_points = sorted(set(ends[::-step][:points]))
        for window in windows:
            for as_of in as_of_points:
                served = top_emerging_clickhouse(db, window, as_of, k, start_us, cutoff_us)
                expected = top_emerging_duckdb(outputs_parquet, window, as_of, k, start_us, cutoff_us)
                problems = compare(served, expected)
                failures += bool(problems)
                checks.append({'window':window,'as_of':as_of,'status':served['status'],'history_windows':served['history_windows'],
                               'topics':[r['topic'] for r in served['rows']],'problems':problems})
    verdict = {'status':'PASS' if not failures else 'FAIL','checks':checks,'failed_checks':failures,
               'ready_checks':sum(c['status']=='ok' for c in checks)}
    Path(directory,'emerging_verdict.json').write_text(json.dumps(verdict,indent=2,default=str))
    return verdict


def topic_bursts_sql(outputs, start_us):
    """Gold table: burst score of every theme in every complete window, via cumulative (running) sums."""
    return f'''WITH totals AS (SELECT window_minutes,window_end,count total FROM {outputs} WHERE metric='articles'),
      themes AS (SELECT o.window_minutes,o.dimension topic,o.window_end,o.count,o.sources,o.count/greatest(1,t.total) AS share
        FROM {outputs} o JOIN totals t USING(window_minutes,window_end)
        WHERE o.metric='theme' AND o.window_end>={start_us}+o.window_minutes*60000000),
      running AS (SELECT *,coalesce(sum(share) OVER w,0) s1,coalesce(sum(share*share) OVER w,0) s2,
          (window_end-({start_us}+window_minutes*60000000))//{SLIDE_US} history_windows FROM themes
        WINDOW w AS (PARTITION BY window_minutes,topic ORDER BY window_end ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING))
      SELECT window_minutes,topic,window_end,count,sources,share,history_windows,
        CASE WHEN history_windows>0 THEN s1/history_windows END historical_mean,
        CASE WHEN history_windows>0 THEN sqrt(greatest(s2/history_windows-pow(s1/history_windows,2),0)) END historical_std,
        (share-historical_mean)/(historical_std+{EPS}) score,share/(historical_mean+{EPS}) lift,
        history_windows>={MIN_HISTORY} AND count>={MIN_COUNT} AND sources>={MIN_SOURCES} ranked
      FROM running'''
