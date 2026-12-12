"""LaTeX tables for the final report, generated from the fetched benchmark results.

Usage (from the repository root):
    .venv/bin/python doc/report_final/figures/make_tables.py remote-results
Writes doc/report_final/tables/*.tex (booktabs rows only; the surrounding table environments live in the chapters).
Numbers use Vietnamese notation: '.' groups thousands, ',' is the decimal mark.
"""
import csv
import datetime as dt
import gzip
import json
import statistics as st
import sys
from pathlib import Path

ROOT = Path(sys.argv[1] if len(sys.argv) > 1 else 'remote-results')
SUITE = ROOT / 'results' / 'suite_b88ac0467404'


def src(path):
    """The file itself, or its gzip-compressed copy (the committed results compress large samples)."""
    path = Path(path)
    return path if path.exists() else path.with_name(path.name + '.gz')


def topen(path):
    p = src(path)
    return gzip.open(p, 'rt') if p.suffix == '.gz' else open(p)
OUT = Path(__file__).resolve().parent.parent / 'tables'
OUT.mkdir(exist_ok=True)
rows = list(csv.DictReader(open(SUITE / 'summary.csv')))


def num(x):
    try:
        return float(x)
    except (TypeError, ValueError):
        return None


def vn(v, d=0):
    if v is None:
        return '--'
    s = f'{v:,.{d}f}'
    return s.replace(',', '\u0001').replace('.', ',').replace('\u0001', '.')


def runs(g):
    return [r for r in rows if r['group'] == g]


def vals(g, f):
    return [num(r[f]) for r in runs(g) if num(r[f]) is not None]


def med(g, f):
    v = vals(g, f)
    return st.median(v) if v else None


def rng(g, f, d=0):
    v = vals(g, f)
    if not v:
        return '--'
    if len(v) == 1:
        return vn(v[0], d)
    return f'{vn(st.median(v), d)} ({vn(min(v), d)}--{vn(max(v), d)})'


def jload(run, name):
    return json.loads((SUITE / run / name).read_text())


def ck(g, field, q='p50'):
    return st.median(jload(r['run_id'], 'checkpoints.json')['summary'][field][q] for r in runs(g))


def tm_cpu(g):
    out = []
    for r in runs(g):
        act = []
        for line in topen(SUITE / r['run_id'] / 'resources.jsonl'):
            x = json.loads(line)
            tm = [p for p in x.get('platform', {}).get('rows', []) if p['container'] == 'taskmanager']
            s = sum(p['cpu_cores'] for p in tm)
            if tm and s > 0.5:
                act.append(s / len(tm))
        out.append(st.mean(act))
    return st.median(out)


def src_lat(g, q):
    return st.median(jload(r['run_id'], 'latency_source.json')['overall']['source_to_processed_ms'][q] / 1000 for r in runs(g))


def write(name, lines):
    (OUT / f'{name}.tex').write_text('\n'.join(lines) + '\n', encoding='utf-8')


# Scale-out
base_b = med('scale_w1', 'bounded_records_per_s')
lines = []
for w, g, p in ((1, 'scale_w1', 2), (2, 'scale_w2', 4), (4, 'scale_w4', 8)):
    b = med(g, 'bounded_records_per_s')
    lines.append(f"{w} & {p} & {len(runs(g))} & {rng(g, 'bounded_records_per_s')} & {vn(b / base_b, 2)} & "
                 f"{vn(med(g, 'processing_s') / 60, 0)} & {vn(tm_cpu(g), 2)} \\\\")
write('scale', lines)

# Throughput by data segment (same records for every worker count)
SEGMENTS = [(1, 10), (10, 20), (20, 40), (40, 60), (60, 80), (80, 88)]


def segment_rates(run):
    xs = [json.loads(l) for l in topen(SUITE / run / 'metrics.jsonl')]
    if not any(x.get('position_partitions') == 16 for x in xs):
        return None
    xs = [x for x in xs if x.get('position') is not None and x.get('position_partitions') == 16]
    out = []
    for a, b in SEGMENTS:
        pa = next(x for x in xs if x['position'] >= a * 1e6); pb = next(x for x in xs if x['position'] >= b * 1e6)
        out.append((pb['position'] - pa['position']) / ((pb['wall_ms'] - pa['wall_ms']) / 1000))
    return out


seg = {}
for w, g in ((1, 'scale_w1'), (2, 'scale_w2'), (4, 'scale_w4')):
    per = [s for s in (segment_rates(r['run_id']) for r in runs(g)) if s]
    seg[w] = [st.median(v) for v in zip(*per)]
lines = []
for i, (a, b) in enumerate(SEGMENTS):
    lines.append(f"{a}--{b} & {vn(seg[1][i])} & {vn(seg[2][i])} & {vn(seg[4][i])} & {vn(seg[2][i] / seg[1][i], 2)} & {vn(seg[4][i] / seg[1][i], 2)} \\\\")
write('segments', lines)

# Rate-limited producer
lines = []
for g, label in (('rate_50', '50\\%'), ('rate_80', '80\\%'), ('rate_100', '100\\%'), ('rate_80_clickhouse', '80\\% + ClickHouse')):
    lines.append(f"{label} & {vn(med(g, 'offered_records_per_s'))} & {vn(med(g, 'steady_records_per_s'))} & "
                 f"{vn(med(g, 'kafka_lag_p95'))} & {vn(med(g, 'kafka_lag_max'))} & {vn(src_lat(g, 'p50'), 2)} & "
                 f"{vn(src_lat(g, 'p95'), 1)} & {vn(src_lat(g, 'p99'), 1)} & {vn(med(g, 'max_backpressure_ms_per_s'))} \\\\")
write('rate', lines)

# Window sizes
lines = []
for g, label in (('windows_15', '15'), ('windows_60', '60'), ('windows_1440', '1440'), ('scale_w4', '15 + 60 + 1440')):
    lines.append(f"{label} & {vn(med(g, 'steady_records_per_s'))} & {vn(med(g, 'bounded_records_per_s'))} & "
                 f"{vn(med(g, 'processing_s') / 60, 1)} & {vn(ck(g, 'state_size') / 1e9, 2)} & {vn(ck(g, 'state_size', 'max') / 1e9, 2)} & "
                 f"{vn(ck(g, 'end_to_end_duration') / 1000, 1)} \\\\")
write('windows', lines)

# Sinks
lines = []
for g, label in (('scale_w4', 'Không ghi ra ngoài'), ('sink_kafka', 'Kafka'),
                 ('sink_clickhouse', 'Kafka + ClickHouse'), ('sink_full', 'Kafka + ClickHouse + Iceberg')):
    v = json.loads(runs(g)[0]['verification'])
    lines.append(f"{label} & {vn(med(g, 'bounded_records_per_s'))} & {vn(med(g, 'steady_records_per_s'))} & "
                 f"{vn(med(g, 'processing_s') / 60, 1)} & {vn(med(g, 'total_s') / 60, 1)} & {'Đạt' if all(x == 'PASS' for x in v.values()) else 'Không đạt'} \\\\")
write('sinks', lines)

# Faults, per run
names = {'fault_kafka_broker': 'Kafka broker', 'fault_tm_completed': 'TaskManager, checkpoint vừa xong',
         'fault_tm_in_progress': 'TaskManager, checkpoint đang chạy', 'fault_consumer': 'Consumer của sink', 'fault_clickhouse': 'Pod ClickHouse'}
lines = []
for g, label in names.items():
    for r in sorted(runs(g), key=lambda r: r['run_id']):
        rep = jload(r['run_id'], 'fault_report.json'); s = rep['semantics']
        rep_n = rep.get('reprocessed_source_records')
        lines.append(f"{label} & {r['run_id'].split('_r')[-1][0]} & {vn(rep.get('detection_s'), 1)} & {vn(rep.get('restore_s'), 1)} & "
                     f"{vn(rep.get('catchup_s'), 1)} & {vn(rep.get('total_recovery_s'), 1)} & {vn(rep_n) if rep_n is not None else '--'} & "
                     f"{vn(s['duplicate_output_emissions'])} & {vn(s['physical_rows'] - s['logical_keys'])} & {vn(s['redelivered_offsets'])} & "
                     f"{'Có' if rep['logical_result_equals_oracle'] else 'Không'} \\\\")
    lines.append('\\addlinespace[2pt]')
write('faults', lines[:-1])

# Emerging topics at noon UTC, 60-minute window
em = json.loads((ROOT / 'results' / 'api' / 'emerging_60_daily_noon.json').read_text())
lines = []
for k, v in em.items():
    day = dt.datetime.fromtimestamp(int(k) / 1e6, dt.timezone.utc).strftime('%d/%m')
    for i, x in enumerate((v.get('rows') or [])[:2]):
        topic = x['topic'].replace('_', '\\_')
        lines.append(f"{day if i == 0 else ''} & \\texttt{{{topic}}} & {x['count']} & {x['sources']} & {vn(100 * x['share'], 2)} & "
                     f"{vn(100 * x['historical_mean'], 3)} & {vn(x['score'], 1)} & {vn(x['lift'], 1)} \\\\")
write('emerging', lines)

# Research: held-out metrics
mm = json.loads((ROOT / 'artifacts' / 'research' / 'model_metrics.json').read_text())
lines = []
for h in (15, 60):
    for a in ('BTCUSDT', 'ETHUSDT', 'SOLUSDT'):
        cells = []
        for m in ('M0', 'M1', 'M2', 'M3'):
            r = next(x for x in mm if x['model'] == m and x['asset'] == a and x['horizon'] == h and x['target'] == 'target_return')
            cells.append(vn(r['mae'] * 1e4, 1))
        das = []
        for m in ('M1', 'M2', 'M3'):
            r = next(x for x in mm if x['model'] == m and x['asset'] == a and x['horizon'] == h and x['target'] == 'target_return')
            das.append(vn(100 * r['directional_accuracy'], 1))
        lines.append(f"{h} & {a} & {' & '.join(cells)} & {' & '.join(das)} \\\\")
write('research', lines)

# Gold tables
gold = json.loads((ROOT / 'results' / 'gold.log').read_text().split('\n', 2)[2])
lines = [f"\\texttt{{{k.replace('_', chr(92) + '_')}}} & {vn(v['rows'])} & {vn(v['clickhouse_rows'])} & {vn(v['iceberg_rows'])} & {'Đạt' if v['status'] == 'PASS' else 'Không đạt'} \\\\"
         for k, v in gold['tables'].items()]
write('gold', lines)

# Resource use under the rate-limited producer (means over samples while the job is active)
def res_use(g):
    per = []
    for r in runs(g):
        acc = {'tm': [], 'tm_mem': [], 'kafka': [], 'kafka_mem': [], 'ch': [], 'runner': []}
        for line in topen(SUITE / r['run_id'] / 'resources.jsonl'):
            rows = json.loads(line).get('platform', {}).get('rows', [])
            tm = [p for p in rows if p['container'] == 'taskmanager']
            if not tm or sum(p['cpu_cores'] for p in tm) <= 0.5:
                continue
            pick = lambda c: [p for p in rows if p['container'] == c]
            acc['tm'].append(sum(p['cpu_cores'] for p in tm))
            acc['tm_mem'].append(st.mean(p['memory_bytes'] for p in tm) / 2**30)
            acc['kafka'].append(sum(p['cpu_cores'] for p in pick('kafka')))
            acc['kafka_mem'].append(sum(p['memory_bytes'] for p in pick('kafka')) / 2**30)
            acc['ch'].append(sum(p['cpu_cores'] for p in pick('clickhouse')))
            acc['runner'].append(sum(p['cpu_cores'] for p in pick('runner')))
        per.append({k: st.mean(v) for k, v in acc.items()})
    return {k: st.median(x[k] for x in per) for k in per[0]}


lines = []
for g, label in (('rate_50', '50\\%'), ('rate_80', '80\\%'), ('rate_100', '100\\%'), ('rate_80_clickhouse', '80\\% + ClickHouse')):
    u = res_use(g)
    lines.append(f"{label} & {vn(u['tm'], 1)} & {vn(u['tm_mem'], 1)} & {vn(u['kafka'], 2)} & {vn(u['kafka_mem'], 1)} & "
                 f"{vn(u['ch'], 2)} & {vn(u['runner'], 2)} \\\\")
write('rate_res', lines)

# End-to-end visibility latency of final windows in ClickHouse, by window length
import pandas as pd


def vis_frame(run, prefault):
    d = pd.read_csv(src(SUITE / run / 'final_latency_a1.csv'))
    if prefault:
        kill = next(e for e in jload(run, 'fault_timeline.json') if e['event'] == 'kill')
        d = d[d.query_visible_ms < kill.get('kill_ms', kill['wall_ms'])]
    return d.assign(flink=d.emit_ms - d.max_producer_ms, sink=d.inserted_ms - d.emit_ms, vis=d.visible_latency_ms)


low = pd.concat([vis_frame(r['run_id'], True) for g in ('fault_kafka_broker', 'fault_tm_completed', 'fault_tm_in_progress',
                                                         'fault_consumer', 'fault_clickhouse') for r in runs(g)])
high = pd.concat([vis_frame(r['run_id'], False) for r in runs('rate_80_clickhouse')])
lines = []
for name, d in (('10\\%', low), ('80\\%', high)):
    for i, (w, x) in enumerate(d.groupby('window_minutes')):
        label = {1: 'Nến 1 phút', 15: '15 phút', 60: '60 phút', 1440: '24 giờ'}[w]
        lines.append(f"{name if i == 0 else ''} & {label} & {vn(len(x))} & {vn(x.flink.median() / 1000, 1)} & "
                     f"{vn(x.sink.median() / 1000, 1)} & {vn(x.vis.median() / 1000, 1)} & {vn(x.vis.quantile(.95) / 1000, 1)} & "
                     f"{vn(x.vis.quantile(.99) / 1000, 1)} \\\\")
    lines.append('\\addlinespace[2pt]')
write('visibility', lines[:-1])

# One test day of the online quant analysis: decisions around the peak of Bitcoin news on 10/06
import datetime as _dt
rec = json.load(topen(SUITE / 'golden_full_69c147' / 'online_research.json'))
real = {x['decision_us']: x['return'] for x in rec
        if x['kind'] == 'outcome' and x['symbol'] == 'BTCUSDT' and x['horizon_minutes'] == 15}
POS = {'Flat': 'Đứng ngoài', 'Long': 'Mua', 'Short': 'Bán'}
lines = []
for hh, mm in ((16, 0), (16, 30), (17, 0), (17, 15), (17, 30), (18, 0)):
    t = int(_dt.datetime(2025, 6, 10, hh, mm, tzinfo=_dt.timezone.utc).timestamp() * 1e6)
    x = next(r for r in rec if r['kind'] == 'signal' and r['symbol'] == 'BTCUSDT' and r['decision_us'] == t)
    f = x['features']
    lines.append(f"{hh:02d}:{mm:02d} & {vn(f['direct_60'])} & {vn(f['news_60'])} & {vn(f['tone_60'], 2)} & "
                 f"{vn(100 * f['return_15'], 3)} & {vn(100 * x['prediction'], 3)} & {vn(100 * real[t], 3)} & "
                 f"{POS[x['position']]} \\\\")
write('quant_day', lines)

# Spread of held-out M3 forecasts vs realized 15-minute returns
import statistics as _st
preds = json.loads((ROOT / 'artifacts' / 'research' / 'predictions.json').read_text())
lines = []
for a, name in (('BTCUSDT', 'BTC'), ('ETHUSDT', 'ETH'), ('SOLUSDT', 'SOL')):
    r = [x for x in preds if x['model'] == 'M3' and x['symbol'] == a]
    px = [100 * x['prediction'] for x in r]; ry = [100 * x['return'] for x in r]
    lines.append(f"{name} & {len(r)} & {vn(_st.pstdev(px), 3)} & {vn(min(px), 3)} & {vn(max(px), 3)} & "
                 f"{vn(_st.pstdev(ry), 3)} & {sum(abs(v) > 0.24 for v in ry)} & 0 \\\\")
write('research_spread', lines)

print('tables ->', OUT)
