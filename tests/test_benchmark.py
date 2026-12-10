"""Benchmark-side invariants: oracle methods agree, burst baseline formulas agree, configs are valid,
throughput/recovery derivations behave, and the Kafka payload matches the Flink record type."""
from pathlib import Path
import random
import re

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import yaml

from finstream.oracle import digest, oracle, verify, verify_digest
from test_semantics import record

SLIDE = 900_000000
MIN = 60_000000


def random_input(path, n=1500, hours=30, seed=7):
    rng = random.Random(seed)
    rows = []
    themes = ['ECON', 'CRYPTO', 'TAX', 'WAR', 'ENERGY']
    for seq in range(n):
        t = rng.randrange(0, hours*60)*MIN + rng.randrange(0, MIN)
        kind = rng.choice(['export', 'mentions', 'gkg', 'gkg', 'trades'])
        ident = f'{kind[0]}{rng.randrange(0, n//3)}'           # repeated ids exercise dedup
        doc = f'https://site{rng.randrange(0, 40)}.org/{rng.randrange(0, 120)}'
        rows.append(record(id=ident, kind=kind, event_us=t, available_us=t+(900_000000 if kind != 'trades' else 0), seq=seq,
                           country=rng.choice(['VN', 'US', 'FR']), category=rng.choice(['01', '14']), document=doc,
                           event_id=f'e{rng.randrange(0, 60)}', source=f'site{rng.randrange(0, 12)}.org',
                           themes=';'.join(rng.sample(themes, rng.randrange(1, 3)))+';', entities=rng.choice(['btc;fed', 'eth', '']),
                           symbol='BTCUSDT' if kind == 'trades' else '', price=100+rng.random(), qty=rng.random(),
                           trade_id=seq, maker=rng.random() < .5, lat=rng.uniform(-60, 60), lon=rng.uniform(-170, 170)))
    rows.sort(key=lambda r: (r['available_us'], r['kind'], r['id']))
    for i, r in enumerate(rows):
        r['seq'] = i
    pq.write_table(pa.Table.from_pylist(rows), path)
    return rows


@pytest.mark.parametrize('metric_windows', [None, {'media': [15, 60], 'media_article': [15, 60]}])
def test_interval_oracle_equals_window_enumeration(tmp_path, metric_windows):
    inp = tmp_path/'input.parquet'; random_input(inp)
    cutoff = 30*60*MIN
    a, b = tmp_path/'interval.parquet', tmp_path/'enumerate.parquet'
    oracle(inp, a, cutoff, metric_windows=metric_windows, method='interval')
    oracle(inp, b, cutoff, metric_windows=metric_windows, method='enumerate')
    verdict = verify(b, a, tmp_path)
    assert verdict['status'] == 'PASS', verdict
    assert verdict['expected_rows'] > 1000
    rows = pq.read_table(a).to_pylist()
    if metric_windows:
        assert not [r for r in rows if r['metric'] in ('media', 'media_article') and r['window_minutes'] == 1440]
    assert {r['window_minutes'] for r in rows} == {1, 15, 60, 1440}


def test_digest_detects_lost_and_duplicated_rows(tmp_path):
    inp = tmp_path/'input.parquet'; random_input(inp, n=400)
    out = tmp_path/'expected.parquet'; oracle(inp, out, 30*60*MIN)
    expected = digest(out)
    assert verify_digest(expected, digest(out), tmp_path)['status'] == 'PASS'
    rows = pq.read_table(out).to_pylist()
    lost = tmp_path/'lost.parquet'; pq.write_table(pa.Table.from_pylist(rows[1:], schema=pq.read_schema(out)), lost)
    assert verify_digest(expected, digest(lost), tmp_path)['status'] == 'FAIL'
    dup = tmp_path/'dup.parquet'; pq.write_table(pa.Table.from_pylist(rows+rows[:1], schema=pq.read_schema(out)), dup)
    assert verify_digest(expected, digest(dup), tmp_path)['status'] == 'FAIL'


def burst_outputs(path, windows=20, seed=3):
    rng = random.Random(seed)
    rows = []
    for k in range(1, windows+1):
        end = k*SLIDE
        total = rng.randrange(30, 60)
        rows.append({'metric': 'articles', 'dimension': 'ALL', 'window_minutes': 15, 'window_end': end, 'count': total, 'sources': 20})
        for topic in ('A', 'B', 'C'):
            if topic == 'C' and k % 3:                       # absent in most windows -> zero share in the baseline
                continue
            count = rng.randrange(1, 12) if k < windows else rng.randrange(10, 25)
            rows.append({'metric': 'theme', 'dimension': topic, 'window_minutes': 15, 'window_end': end,
                         'count': count, 'sources': rng.randrange(3, 8)})
    pq.write_table(pa.Table.from_pylist(rows), path)
    return rows


def test_cumulative_burst_baseline_batch_equals_gold_running_sums(tmp_path):
    from finstream.burst import MIN_HISTORY, topic_bursts_sql, top_emerging_duckdb
    from finstream.prepare import connection, sqlstr
    path = tmp_path/'outputs.parquet'; burst_outputs(path)
    t_star = 20*SLIDE
    ranked = top_emerging_duckdb(path, 15, t_star, 10, 0, t_star)
    assert ranked['status'] == 'ok' and ranked['history_windows'] == 19 >= MIN_HISTORY
    con = connection()
    gold = {r[0]: r for r in con.execute(f"SELECT topic,score,historical_mean,historical_std,history_windows FROM ({topic_bursts_sql(f'read_parquet({sqlstr(path)})', 0)}) "
                                         f"WHERE window_minutes=15 AND window_end={t_star}").fetchall()}
    con.close()
    assert ranked['rows']
    for row in ranked['rows']:
        g = gold[row['topic']]
        assert g[4] == ranked['history_windows']
        assert g[1] == pytest.approx(row['score'], rel=1e-9, abs=1e-9)
        assert g[2] == pytest.approx(row['historical_mean'], rel=1e-9)


def test_burst_baseline_not_ready_below_minimum_history(tmp_path):
    from finstream.burst import MIN_HISTORY, top_emerging_duckdb
    path = tmp_path/'outputs.parquet'; burst_outputs(path)
    early = MIN_HISTORY*SLIDE                              # fewer than MIN_HISTORY complete prior windows
    result = top_emerging_duckdb(path, 15, early, 10, 0, 20*SLIDE)
    assert result['status'] == 'baseline_not_ready' and result['rows'] == []
    # Baseline start is the replay start, not a fixed look-back: a later start shortens the history.
    late_start = top_emerging_duckdb(path, 15, 20*SLIDE, 10, 15*SLIDE, 20*SLIDE)
    assert late_start['status'] == 'baseline_not_ready'


def test_kafka_payload_fields_match_flink_record():
    java = Path('streaming/src/main/java/io/finstream/Job.java').read_text()
    body = java[java.index('public static class R'):]
    body = body[:body.index('R copy()') if 'R copy()' in body else body.index('}')]
    fields = set()
    for decl in re.findall(r'public\s+(?:String|long|int|double|Double|boolean)\s+([^;]+);', body):
        fields |= {part.split('=')[0].strip() for part in decl.split(',')}
    runtime = {'ingest_ms', 'kafka_offset', 'kafka_partition', 'producer_ms'}   # set from Kafka metadata in Flink
    assert fields - runtime <= set(record())


def expanded(path):
    from finstream.harness import expand
    config = yaml.safe_load(Path(path).read_text())
    return config, [r for phase in expand(config) for r in phase['runs']], expand(config)


@pytest.mark.parametrize('path', ['configs/remote.yaml', 'configs/smoke.yaml'])
def test_suite_configs_are_consistent(path):
    config, runs, phases = expanded(path)
    assert phases[0]['gate'] and phases[0]['name'] == 'golden'
    names = [p['name'] for p in phases]
    groups_before = {}
    for i, phase in enumerate(phases):
        for r in phase['runs']:
            assert r['slice'] in config['slices']
            assert int(r['parallelism']) <= config['partitions']
            assert int(r['parallelism']) <= int(r['workers'])*int(r.get('slots_per_worker', 1))
            assert r['sink'] in ('full', 'clickhouse', 'kafka', 'blackhole')
            if r.get('fault') in ('consumer', 'clickhouse'):
                assert r['sink'] in ('clickhouse', 'full')
            if isinstance(r.get('rate'), dict):
                assert r['rate']['of'] in groups_before, f"{r['name']} references a later group"
        for r in phase['runs']:
            groups_before[r['group']] = phase['name']
    text = Path(path).read_text()
    assert not re.search(r'\d{4}-\d{2}-\d{2}', text), 'no calendar dates in suite configs'
    assert names == list(dict.fromkeys(names))


def test_remote_scale_points_have_enough_partitions_and_repeats():
    config, runs, _ = expanded('configs/remote.yaml')
    scale = [r for r in runs if r['phase'] == 'scale']
    by_workers = {}
    for r in scale:
        by_workers.setdefault(r['workers'], []).append(r)
    assert sorted(by_workers) == [1, 2, 4]
    # The 1-worker point (~3.5 h per drain) runs once; the points that carry the scaling ratio repeat.
    assert len(by_workers[1]) >= 1 and all(len(by_workers[w]) >= 3 for w in (2, 4))
    assert max(r['parallelism'] for r in scale) <= config['partitions']


def test_rate_resolution_uses_measured_capacity():
    from finstream.harness import resolve_rate
    rows = [{'group': 'scale_w4', 'status': 'PASS', 'bounded_records_per_s': v} for v in (100., 120., 80.)]
    rows.append({'group': 'scale_w4', 'status': 'FAIL', 'bounded_records_per_s': 1e9})
    cfg = resolve_rate({'rate': {'of': 'scale_w4', 'fraction': 0.5}}, rows)
    assert cfg['rate'] == 50.0 and cfg['rate_reference']['median_capacity'] == 100.
    with pytest.raises(RuntimeError, match='INVALID'):
        resolve_rate({'rate': {'of': 'missing', 'fraction': 1}}, rows)


def samples_line(start, seconds, rate, pending=0, step=2):
    return [{'wall_ms': start+i*1000, 'position': rate*i, 'pending_records': pending,
             'load': [{'name': 'src', 'busyTimeMsPerSecond_max': 500, 'busyTimeMsPerSecond_avg': 400,
                       'backPressuredTimeMsPerSecond_max': 100, 'backPressuredTimeMsPerSecond_avg': 50, 'idleTimeMsPerSecond_avg': 100}]}
            for i in range(0, seconds+1, step)]


def test_steady_state_throughput_excludes_warmup_and_tail():
    from finstream.monitor import throughput
    start = 1_000_000
    samples = samples_line(start, 2000, 1000, pending=5000)
    # Slow start-up: first 200 s at a tenth of the rate.
    for s in samples:
        t = (s['wall_ms']-start)/1000
        s['position'] = 100*t if t < 200 else 20_000+1000*(t-200)
    total = int(samples[-1]['position'])
    result = throughput(samples, total, start, samples[-1]['wall_ms'], warmup_s=300, measure_s=900, min_measure_s=60,
                        mean_message_bytes=500, raw_bytes_per_record=1000)
    steady = result['steady_state']
    assert steady['status'] == 'MEASURED' and steady['records_per_s'] == pytest.approx(1000, rel=1e-6)
    assert steady['raw_equivalent_GBps'] == pytest.approx(1e-3)
    assert result['bounded_records_per_s'] < steady['records_per_s']
    assert result['kafka_lag_records']['p95'] == 5000
    assert result['max_operator_backpressure_ms_per_s'] == 100
    short = throughput(samples[:60], 1000, start, samples[59]['wall_ms'])
    assert short['steady_state']['status'] == 'TOO_SHORT'


def test_recovery_report_flink_and_sink_faults():
    from finstream.monitor import recovery_report
    start = 0
    samples = [{'wall_ms': start+i*1000, 'position': 100*i, 'pending_records': 50} for i in range(60)]
    samples += [{'wall_ms': start+i*1000, 'position': 100*(i-20), 'pending_records': 5000-(i-65)*400} for i in range(65, 80)]
    samples += [{'wall_ms': start+i*1000, 'position': 100*i, 'pending_records': 60} for i in range(80, 140)]
    timeline = [{'event': 'kill', 'wall_ms': 60_000, 'kill_ms': 60_000, 'target': 'taskmanager', 'victim': 'tm-0'},
                {'event': 'jobmanager_failure_timestamp', 'wall_ms': 63_000, 'failure_ms': 62_000},
                {'event': 'running_restored', 'wall_ms': 65_000, 'restored': {'id': 7}}]
    report = recovery_report(timeline, samples)
    assert report['status'] == 'MEASURED'
    assert report['detection_s'] == 2 and report['restore_s'] == 3
    assert report['reprocessed_source_records'] == 5900-4500
    assert report['total_recovery_s'] == pytest.approx(report['detection_s']+report['restore_s']+report['catchup_s'])
    sink = [{'wall_ms': i*1000, 'sink_committed': 10*i if i < 60 or i >= 75 else 590, 'sink_lag': 20 if i < 60 or i > 90 else 3000}
            for i in range(140)]
    timeline = [{'event': 'kill', 'wall_ms': 60_000, 'target': 'hot-sink-consumer', 'pid': 1},
                {'event': 'restart', 'wall_ms': 70_000, 'target': 'hot-sink-consumer', 'attempt': 2}]
    report = recovery_report(timeline, sink)
    assert report['lag_metric'] == 'sink_lag' and report['detection_s'] == 10 and report['restore_s'] == 5
    assert report['status'] == 'MEASURED' and report['total_recovery_s'] == 31  # kill at 60 s, lag back at 91 s


def test_recovery_report_jittered_samples_and_sawtooth_lag():
    """Real samples are ~2.02 s apart (never exactly stable_s after a sample) and sink lag is a sawtooth; neither
    may push catch-up to the end of the run."""
    from finstream.monitor import recovery_report
    step = 2023
    flink = [{'wall_ms': i*step, 'position': 100*i, 'pending_records': 0} for i in range(400)]
    timeline = [{'event': 'kill', 'wall_ms': 100*step, 'kill_ms': 100*step, 'target': 'taskmanager'},
                {'event': 'jobmanager_failure_timestamp', 'wall_ms': 100*step, 'failure_ms': 100*step},
                {'event': 'running_restored', 'wall_ms': 110*step, 'restored': {'id': 3}}]
    report = recovery_report(timeline, flink, rate=100)
    assert report['catchup_s'] == 0 and report['total_recovery_s'] == pytest.approx(10*step/1000)
    saw = lambda i: 30_000 if i % 2 else 75_000                      # batched commits: steady-state sawtooth
    sink = [{'wall_ms': i*step, 'sink_committed': 1000*i if i < 100 or i >= 115 else 99_000,
             'sink_lag': 800_000 if 100 <= i < 125 else saw(i)} for i in range(400)]
    timeline = [{'event': 'kill', 'wall_ms': 100*step, 'target': 'hot-sink-consumer', 'pid': 1},
                {'event': 'restart', 'wall_ms': 105*step, 'target': 'hot-sink-consumer', 'attempt': 2}]
    report = recovery_report(timeline, sink)
    assert report['status'] == 'MEASURED'
    assert report['total_recovery_s'] == pytest.approx(25*step/1000)    # back inside the pre-fault envelope at i=125
