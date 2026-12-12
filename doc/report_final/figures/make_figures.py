"""Figures for the final report, drawn from the fetched benchmark results.

Usage (from the repository root):
    .venv/bin/python doc/report_final/figures/make_figures.py remote-results
Writes PNGs into doc/report_final/images/.
"""
import csv
import gzip
import json
import numpy as np
import statistics as st
import sys
from pathlib import Path

import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt

ROOT = Path(sys.argv[1] if len(sys.argv) > 1 else 'remote-results')
SUITE = ROOT / 'results' / 'suite_b88ac0467404'


def src(path):
    """The file itself, or its gzip-compressed copy (the committed results compress large samples)."""
    path = Path(path)
    return path if path.exists() else path.with_name(path.name + '.gz')


def topen(path):
    p = src(path)
    return gzip.open(p, 'rt') if p.suffix == '.gz' else open(p)
OUT = Path(__file__).resolve().parent.parent / 'images'
OUT.mkdir(exist_ok=True)

# Categorical slots in fixed order (validated light palette), recessive axes.
C = ['#257de0', '#f47230', '#00b894', '#f2a600', '#ee7fac', '#008a17']
INK, INK2, GRID = '#191919', '#666666', '#e4e4e4'
plt.rcParams.update({
    'font.size': 9.5, 'axes.edgecolor': INK2, 'axes.labelcolor': INK, 'xtick.color': INK2, 'ytick.color': INK2,
    'axes.spines.top': False, 'axes.spines.right': False, 'axes.grid': True, 'grid.color': GRID,
    'grid.linewidth': 0.6, 'axes.axisbelow': True, 'legend.frameon': False, 'axes.titlesize': 10,
    'axes.titleweight': 'bold', 'lines.linewidth': 2, 'savefig.dpi': 200, 'savefig.bbox': 'tight',
})
BAR = dict(edgecolor='white', linewidth=1.2)

rows = list(csv.DictReader(open(SUITE / 'summary.csv')))


def num(x):
    try:
        return float(x)
    except (TypeError, ValueError):
        return None


def runs(group):
    return [r for r in rows if r['group'] == group]


def med(group, field):
    v = [num(r[field]) for r in runs(group) if num(r[field]) is not None]
    return st.median(v) if v else None


def vn(v, d=0):
    s = f'{v:,.{d}f}'
    return s.replace(',', '\u0001').replace('.', ',').replace('\u0001', '.')


def kfmt(v):
    return vn(v)


plt.rcParams['axes.formatter.use_locale'] = False
from matplotlib.ticker import FuncFormatter
VN = FuncFormatter(lambda x, _: vn(x, 0) if abs(x) >= 1 or x == 0 else vn(x, 1))


# 1. Dataset composition -------------------------------------------------------------------------------------------
audit = json.loads((ROOT / 'artifacts' / 'data_audit.json').read_text())['totals']
names = {'trades': 'Giao dịch Binance', 'gkg': 'GDELT GKG', 'mentions': 'GDELT Mentions', 'export': 'GDELT Events'}
keys = ['trades', 'gkg', 'mentions', 'export']
fig, (a, b) = plt.subplots(1, 2, figsize=(8.6, 2.8))
y = range(len(keys))
for ax, field, scale, label in ((a, 'rows', 1e6, 'Số bản ghi (triệu)'), (b, 'expanded_bytes', 1e9, 'Dung lượng sau giải nén (GB)')):
    vals = [audit[k][field] / scale for k in keys]
    ax.barh(y, vals, color=C[0], height=0.6, **BAR)
    ax.set_yticks(list(y), [names[k] for k in keys]); ax.invert_yaxis(); ax.set_xlabel(label); ax.grid(axis='y', visible=False)
    for i, v in zip(y, vals):
        ax.text(v, i, ' ' + vn(v, 1), va='center', color=INK, fontsize=8.5)
    ax.set_xlim(0, max(vals) * 1.22)
b.set_yticklabels([])
a.set_title('Số bản ghi theo nguồn'); b.set_title('Dung lượng theo nguồn')
fig.tight_layout(); fig.savefig(OUT / 'fig_dataset.png'); plt.close(fig)

# 2. Scale-out ---------------------------------------------------------------------------------------------------
W = [1, 2, 4]
groups = {1: 'scale_w1', 2: 'scale_w2', 4: 'scale_w4'}
SEGMENTS = [(1, 10), (10, 20), (20, 40), (40, 60), (60, 80), (80, 88)]


def segment_rates(run):
    xs = [json.loads(l) for l in topen(SUITE / run / 'metrics.jsonl')]
    xs = [x for x in xs if x.get('position') is not None and x.get('position_partitions') == 16]
    out = []
    for a, b in SEGMENTS:
        pa = next(x for x in xs if x['position'] >= a * 1e6); pb = next(x for x in xs if x['position'] >= b * 1e6)
        out.append((pb['position'] - pa['position']) / ((pb['wall_ms'] - pa['wall_ms']) / 1000))
    return out


def full_coverage(run):
    return any(json.loads(l).get('position_partitions') == 16 for l in topen(SUITE / run / 'metrics.jsonl'))


seg = {w: [st.median(v) for v in zip(*[segment_rates(r['run_id']) for r in runs(groups[w]) if full_coverage(r['run_id'])])] for w in W}
fig, (a, b) = plt.subplots(1, 2, figsize=(8.6, 3.1))
m = [med(groups[w], 'bounded_records_per_s') for w in W]
lo = [m[i] - min(num(r['bounded_records_per_s']) for r in runs(groups[w])) for i, w in enumerate(W)]
hi = [max(num(r['bounded_records_per_s']) for r in runs(groups[w])) - m[i] for i, w in enumerate(W)]
a.errorbar(W, m, yerr=[lo, hi], marker='o', ms=6, capsize=3, color=C[0], label='đo được')
a.plot(W, [m[0] * w for w in W], '--', color=INK2, linewidth=1, label='tuyến tính theo 1 worker')
for w, v in zip(W, m):
    a.annotate(kfmt(v), (w, v), textcoords='offset points', xytext=(8, -12) if w == 1 else (-10, 4),
               ha='left' if w == 1 else 'right', fontsize=8, color=INK)
a.set_xticks(W); a.set_xlabel('Số worker (mỗi worker một node)'); a.set_ylabel('bản ghi/s (trung vị)'); a.yaxis.set_major_formatter(VN)
a.set_title('Thông lượng tính trên toàn lượt chạy'); a.legend(fontsize=8, loc='upper left')
labels = [f'{x}–{y}' for x, y in SEGMENTS]
xi = range(len(SEGMENTS))
for j, w in enumerate((2, 4)):
    sp = [v / u for v, u in zip(seg[w], seg[1])]
    b.plot(xi, sp, marker='o', ms=6, color=C[j + 2], label=f'{w} worker')
    b.axhline(w, color=C[j + 2], linewidth=1, linestyle='--')
    b.annotate(f'tuyến tính ×{w}', (len(SEGMENTS) - 1, w), textcoords='offset points', xytext=(0, -11), ha='right', fontsize=7.5, color=INK2)
b.set_xticks(list(xi), labels, fontsize=8); b.set_xlabel('Đoạn dữ liệu (triệu bản ghi đầu tiên)'); b.set_ylabel('hệ số tăng tốc so với 1 worker')
b.set_ylim(0, 6.2); b.set_title('Hệ số tăng tốc trên cùng đoạn dữ liệu'); b.legend(fontsize=8, loc='lower right')
fig.tight_layout(); fig.savefig(OUT / 'fig_scale.png'); plt.close(fig)


# 3. Progress curves (records processed vs elapsed time) -----------------------------------------------------------
def progress(run):
    xs = [json.loads(l) for l in topen(SUITE / run / 'metrics.jsonl')]
    xs = [x for x in xs if x.get('position') is not None]
    t0 = xs[0]['wall_ms']
    return [(x['wall_ms'] - t0) / 60000 for x in xs], [x['position'] / 1e6 for x in xs]


fig, ax = plt.subplots(figsize=(8.6, 3.0))
for j, (run, label) in enumerate((('scale_w1_095eee', '1 worker'), ('scale_w2_r2_99075d', '2 worker'), ('scale_w4_r2_99075d', '4 worker'))):
    t, p = progress(run)
    ax.plot(t, p, color=C[j], label=label)
    ax.annotate(f'{label}: {t[-1]:.0f} phút', (t[-1], p[-1]), textcoords='offset points', xytext=(-4, 6), ha='right', fontsize=8, color=INK)
ax.set_ylim(0, 105); ax.set_xlabel('Thời gian kể từ khi khởi chạy job (phút)'); ax.set_ylabel('Bản ghi đã đọc (triệu)'); ax.xaxis.set_major_formatter(VN)
ax.set_title('Tiến độ xử lý 89,2 triệu bản ghi tồn trong Kafka'); ax.legend(loc='center right')
fig.tight_layout(); fig.savefig(OUT / 'fig_progress.png'); plt.close(fig)

# 4. Rate-limited producer ---------------------------------------------------------------------------------------
rate_groups = [('rate_50', '50%'), ('rate_80', '80%'), ('rate_100', '100%')]


def src_latency(group, q):
    v = []
    for r in runs(group):
        lat = json.loads((SUITE / r['run_id'] / 'latency_source.json').read_text())['overall']['source_to_processed_ms']
        v.append(lat[q] / 1000)
    return st.median(v)


fig, (a, b) = plt.subplots(1, 2, figsize=(8.6, 3.0))
x = range(len(rate_groups))
lag = [max(med(g, 'kafka_lag_p95'), 1) for g, _ in rate_groups]
a.bar(x, lag, color=C[0], width=0.55, **BAR)
a.set_yscale('log'); a.set_xticks(list(x), [l for _, l in rate_groups]); a.set_xlabel('Tốc độ phát / năng lực 4 worker')
a.set_ylabel('lag p95 (bản ghi, thang log)'); a.set_title('Lag của Kafka (trung vị 2 lượt)'); a.set_ylim(0.5, 2e7)
for i, (g, _) in enumerate(rate_groups):
    v = med(g, 'kafka_lag_p95')
    a.text(i, max(v, 1) * 1.4, vn(v), ha='center', fontsize=8, color=INK)
w = 0.36
for j, q in enumerate(('p50', 'p99')):
    vals = [src_latency(g, q) for g, _ in rate_groups]
    b.bar([i + (j - 0.5) * w for i in x], vals, w, color=C[j], label=q, **BAR)
    for i, v in enumerate(vals):
        b.text(i + (j - 0.5) * w, v * 1.35, vn(v, 1) if v < 10 else vn(v), ha='center', fontsize=7.5, color=INK)
b.set_yscale('log'); b.set_xticks(list(x), [l for _, l in rate_groups]); b.set_xlabel('Tốc độ phát / năng lực 4 worker')
b.set_ylabel('giây (thang log)'); b.set_title('Độ trễ từ Kafka tới khi xử lý xong'); b.legend(loc='upper left'); b.set_ylim(0.03, 2000)
fig.tight_layout(); fig.savefig(OUT / 'fig_rate.png'); plt.close(fig)

# 5. Window sizes ------------------------------------------------------------------------------------------------
wg = [('windows_15', '15'), ('windows_60', '60'), ('windows_1440', '1440'), ('scale_w4', '15+60+1440')]


def ck(group, field):
    v = []
    for r in runs(group):
        s = json.loads((SUITE / r['run_id'] / 'checkpoints.json').read_text())['summary']
        v.append(s[field]['p50'])
    return st.median(v)


fig, (a, b, c) = plt.subplots(1, 3, figsize=(8.6, 2.8))
x = list(range(len(wg)))
for ax, vals, title, fmt in (
        (a, [med(g, 'steady_records_per_s') / 1000 for g, _ in wg], 'Thông lượng (nghìn bản ghi/s)', 1),
        (b, [ck(g, 'state_size') / 1e9 for g, _ in wg], 'Kích thước state p50 (GB)', 2),
        (c, [ck(g, 'end_to_end_duration') / 1000 for g, _ in wg], 'Thời gian checkpoint p50 (giây)', 1)):
    ax.bar(x, vals, color=C[0], width=0.6, **BAR)
    ax.set_xticks(x, [l for _, l in wg], fontsize=8); ax.set_title(title, fontsize=9); ax.set_ylim(0, max(vals) * 1.2)
    for i, v in enumerate(vals):
        ax.text(i, v, vn(v, fmt), ha='center', va='bottom', fontsize=8, color=INK)
    ax.set_xlabel('Cửa sổ (phút)', fontsize=8.5)
fig.tight_layout(); fig.savefig(OUT / 'fig_windows.png'); plt.close(fig)

# 6. Fault recovery: phases (median of 2 repeats) ------------------------------------------------------------------
faults = [('fault_kafka_broker', 'Kafka broker'), ('fault_tm_completed', 'TaskManager, checkpoint xong'),
          ('fault_tm_in_progress', 'TaskManager, checkpoint đang chạy'), ('fault_consumer', 'Consumer của sink'), ('fault_clickhouse', 'ClickHouse')]
fig, ax = plt.subplots(figsize=(8.6, 2.9))
phases = [('detection_s', 'phát hiện'), ('restore_s', 'khôi phục'), ('catchup_s', 'bắt kịp')]
for i, (g, label) in enumerate(faults):
    left = 0
    for j, (f, pl) in enumerate(phases):
        v = med(g, f) or 0
        ax.barh(i, v, left=left, color=C[j], height=0.6, label=pl if i == 0 else None, **BAR)
        left += v
    tot = med(g, 'total_recovery_s')
    ax.text(left, i, '  ' + vn(tot, 1) + ' giây', va='center', fontsize=8.5, color=INK)
ax.set_yticks(range(len(faults)), [l for _, l in faults]); ax.invert_yaxis(); ax.grid(axis='y', visible=False)
ax.set_xlabel('giây (trung vị 2 lượt)'); ax.set_xlim(0, 390); ax.set_title('Thời gian phục hồi theo loại lỗi')
ax.legend(loc='upper right', ncol=3)
fig.tight_layout(); fig.savefig(OUT / 'fig_faults.png'); plt.close(fig)


# 7. Lag around the fault ----------------------------------------------------------------------------------------
def around(run, field):
    rep = json.loads((SUITE / run / 'fault_report.json').read_text())
    kill = rep['kill_ms']
    xs = [json.loads(l) for l in topen(SUITE / run / 'metrics.jsonl')]
    pts = [((x['wall_ms'] - kill) / 1000, x.get(field)) for x in xs if x.get(field) is not None]
    return [p for p in pts if -60 <= p[0] <= 360], rep


fig, axes = plt.subplots(1, 3, figsize=(8.6, 2.8))
for ax, (run, field, title, ylabel) in zip(axes, (
        ('fault_tm_in_progress_r1_b88ac0', 'pending_records', 'Dừng đột ngột TaskManager', 'lag tại nguồn Kafka (bản ghi)'),
        ('fault_consumer_r1_b88ac0', 'sink_lag', 'Dừng đột ngột consumer của sink', 'lag của sink (nghìn bản ghi)'),
        ('fault_clickhouse_r1_b88ac0', 'sink_lag', 'Xoá pod ClickHouse', 'lag của sink (nghìn bản ghi)'))):
    pts, rep = around(run, field)
    k = 1 if field == 'pending_records' else 1000
    ax.plot([p[0] for p in pts], [p[1] / k for p in pts], color=C[0], linewidth=1.6)
    ax.axvline(0, color='#ec4647', linewidth=1, linestyle='--')
    end = rep['total_recovery_s']
    ax.axvspan(0, end, color=C[3], alpha=0.15, linewidth=0)
    ax.set_title(f'{title}\n(phục hồi {vn(end)} giây)', fontsize=9); ax.set_xlabel('giây kể từ lúc gây lỗi', fontsize=8.5); ax.yaxis.set_major_formatter(VN)
    ax.set_ylabel(ylabel, fontsize=8.5)
fig.tight_layout(); fig.savefig(OUT / 'fig_fault_lag.png'); plt.close(fig)


# 9. One test day of the online quant analysis for BTC ---------------------------------------------------------------
def quant_day(symbol='BTCUSDT', day='2025-06-10'):
    """Online signals and realized 15-minute outcomes of the full-data run, one row per 15-minute decision."""
    import datetime as dt
    rec = json.load(topen(SUITE / 'golden_full_69c147' / 'online_research.json'))
    t0 = int(dt.datetime.fromisoformat(day).replace(tzinfo=dt.timezone.utc).timestamp() * 1e6)
    out = {x['decision_us']: x['return'] for x in rec
           if x['kind'] == 'outcome' and x['symbol'] == symbol and x['horizon_minutes'] == 15}
    sig = sorted((x for x in rec if x['kind'] == 'signal' and x['symbol'] == symbol
                  and t0 < x['decision_us'] <= t0 + 86_400_000_000), key=lambda x: x['decision_us'])
    return [dict(h=(x['decision_us'] - t0) / 3.6e9, t=x['decision_us'], f=x['features'], pred=x['prediction'],
                 thr=0.0024, pos=x['position'], real=out.get(x['decision_us'])) for x in sig]


import math
q = quant_day()
h = [r['h'] for r in q]
price, acc = [], 0.0
for r in q:
    acc += r['f']['return_15']
    price.append(100 * math.exp(acc))
fig, axes = plt.subplots(3, 1, figsize=(7.2, 6.4), sharex=True, gridspec_kw=dict(height_ratios=[1, 0.8, 1.1]))
ax = axes[0]
ax.plot([0] + h, [100] + price, color=C[0], lw=1.6)
ax.set_ylabel('Giá BTC\n(00:00 = 100)'); ax.set_title('Phân tích trực tuyến cho BTC trong ngày 10/06/2025 (giờ UTC)')
ax.yaxis.set_major_formatter(FuncFormatter(lambda x, _: vn(x, 1)))
ax = axes[1]
ax.bar(h, [r['f']['direct_60'] for r in q], width=0.22, color=C[1], linewidth=0)
ax.set_ylabel('Bài nhắc tới\nBitcoin (60 phút)')
ax = axes[2]
thr = q[0]['thr'] * 100
ax.axhspan(-thr, thr, color='#f2f2f2', zorder=0)
ax.axhline(thr, color=INK2, lw=0.8, ls='--'); ax.axhline(-thr, color=INK2, lw=0.8, ls='--')
ax.plot(h, [100 * r['real'] if r['real'] is not None else float('nan') for r in q], color=INK2, lw=1, label='lợi suất thực tế 15 phút tới')
ax.plot(h, [100 * r['pred'] for r in q], color=C[2], lw=2, label='dự báo của mô hình M3')
ax.text(0.3, thr + 0.02, f'ngưỡng mở vị thế ±{vn(thr, 2)}%', fontsize=8, color=INK2, va='bottom')
ax.set_ylabel('Lợi suất (%)'); ax.set_xlabel('giờ trong ngày')
ax.yaxis.set_major_formatter(FuncFormatter(lambda x, _: vn(x, 1)))
ax.legend(loc='lower left', fontsize=8, ncol=2)
ax.set_xlim(0, 24); ax.set_xticks(range(0, 25, 3))
fig.align_ylabels(axes); fig.tight_layout(); fig.savefig(OUT / 'fig_quant_day.png'); plt.close(fig)

# Forecasting model ------------------------------------------------------------------------------------------------
# (a) What a decision at time t may use: feature windows end at t; the target and the simulated trade come after t.
def tpos(m):
    """Minutes relative to t -> x position; the stretch before t-60 is compressed."""
    if m <= -60:
        return -2 - (-60 - m) / 1380 * 1.2
    return m / 30 if m <= 0 else m / 15 * 1.7


rows_tl = [
    ('news_1440', -1440, 0, C[1]),
    ('news_60, tone_60, direct_60, indirect_60', -60, 0, C[1]),
    ('news_15', -15, 0, C[1]),
    ('return_60, volatility_60, volume_60, trade_count_60', -60, 0, C[0]),
    ('return_15', -15, 0, C[0]),
    ('mục tiêu $y=\\ln(P_{t+15}/P_t)$', 0, 15, C[2]),
    ('lệnh giả định: mua $t{+}1$, bán $t{+}16$', 1, 16, C[3]),
]
fig, ax = plt.subplots(figsize=(8.6, 3.3))
for i, (label, a0, a1, col) in enumerate(rows_tl):
    ax.barh(i, tpos(a1) - tpos(a0), left=tpos(a0), height=0.56, color=col, linewidth=0)
ax.set_yticks(range(len(rows_tl)), [r[0] for r in rows_tl], fontsize=8.5)
ax.invert_yaxis()
ticks = [-1440, -60, -15, 0, 1, 15, 16]
ax.set_xticks([tpos(m) for m in ticks], ['$t-24$ giờ', '$t-60$', '$t-15$', '$t$\nquyết định', '', '$t+15$', ''])
ax.axvline(0, color=INK, lw=1.2)
ax.grid(axis='y', visible=False)
ax.axvspan(tpos(-60) - 0.12, tpos(-60) - 0.05, color='white', zorder=3)  # break in the compressed axis
ax.text(tpos(-60) - 0.08, len(rows_tl) - 0.35, '//', ha='center', va='center', fontsize=9, color=INK2)
ax.text(1.0, -0.24, 'Tin GDELT trong tệp có nhãn $\\tau$ được dùng từ $\\tau+15$ phút; chỉ dùng nến giá đã đóng.',
        transform=ax.transAxes, ha='right', va='top', fontsize=8, color=INK2)
from matplotlib.patches import Patch
ax.legend(handles=[Patch(color=C[1], label='đặc trưng tin tức'), Patch(color=C[0], label='đặc trưng thị trường'),
                   Patch(color=C[2], label='đại lượng cần dự báo'), Patch(color=C[3], label='mô phỏng giao dịch')],
          loc='lower left', bbox_to_anchor=(0, 1.0), ncol=4, fontsize=8)
ax.set_xlim(tpos(-1440) - 0.05, tpos(16) + 0.1)
fig.tight_layout(); fig.savefig(OUT / 'fig_model_timeline.png'); plt.close(fig)

# (b) Standardized coefficients of M3 for the 15-minute return
models = json.loads((ROOT / 'artifacts' / 'research' / 'models.json').read_text())['models']
m3 = next(e for e in models if e['model'] == 'M3' and e['horizon'] == 15 and e['target'] == 'target_return')
coef = [100 * c for c in m3['coef']]
fig, ax = plt.subplots(figsize=(7.2, 3.4))
yy = range(len(coef))
cols = [C[1] if f in ('news_15', 'news_60', 'news_1440', 'tone_60', 'direct_60', 'indirect_60') else C[0] for f in m3['features']]
ax.barh(yy, coef, color=cols, height=0.62, **BAR)
ax.set_yticks(list(yy), m3['features'], fontsize=8.5); ax.invert_yaxis(); ax.grid(axis='y', visible=False)
ax.axvline(0, color=INK2, lw=0.8)
for i, v in zip(yy, coef):
    ax.text(v + (0.0012 if v >= 0 else -0.0012), i, vn(v, 4), va='center', ha='left' if v >= 0 else 'right', fontsize=8, color=INK)
lim = max(abs(v) for v in coef) * 1.45
ax.set_xlim(-lim, lim)
ax.xaxis.set_major_formatter(FuncFormatter(lambda x, _: vn(x, 2)))
ax.set_xlabel('thay đổi của lợi suất dự báo (%) khi đặc trưng tăng một độ lệch chuẩn')
ax.set_title(f"Hệ số của mô hình M3, khoảng dự báo 15 phút ($\\alpha$ = {vn(m3['alpha'])}, $\\beta_0$ = {vn(100 * m3['intercept'], 4)}%)")
ax.legend(handles=[Patch(color=C[1], label='tin tức'), Patch(color=C[0], label='thị trường')], loc='lower right', fontsize=8)
fig.tight_layout(); fig.savefig(OUT / 'fig_model_coef.png'); plt.close(fig)

# (c) Held-out forecasts vs realized 15-minute returns: the forecasts never reach the cost threshold
preds = json.load(open(ROOT / 'artifacts' / 'research' / 'predictions.json'))
thr = 0.24
fig, axes = plt.subplots(1, 3, figsize=(8.6, 3.2), sharey=True)
for ax, sym, name in zip(axes, ('BTCUSDT', 'ETHUSDT', 'SOLUSDT'), ('BTC', 'ETH', 'SOL')):
    r = [x for x in preds if x['model'] == 'M3' and x['symbol'] == sym]
    px = [100 * x['prediction'] for x in r]; ry = [100 * x['return'] for x in r]
    ax.axvspan(thr, 0.5, color='#e6f6f1', zorder=0)
    ax.axhspan(-thr, thr, color='#f2f2f2', zorder=0)
    ax.axvline(thr, color=C[2], lw=1, ls='--')
    ax.scatter(px, ry, s=9, color=C[0], alpha=0.6, linewidth=0)
    corr = float(np.corrcoef(px, ry)[0, 1])
    ax.set_title(name)
    ax.text(0.04, 0.97, f'r = {vn(corr, 2)}\n0 lệnh mua', transform=ax.transAxes, ha='left', va='top', fontsize=8, color=INK)
    ax.set_xlim(-0.3, 0.4); ax.set_ylim(-1.6, 1.6)
    ax.xaxis.set_major_formatter(FuncFormatter(lambda x, _: vn(x, 1)))
    ax.set_xlabel('lợi suất dự báo (%)')
axes[0].set_ylabel('lợi suất thực tế 15 phút tới (%)')
axes[0].yaxis.set_major_formatter(FuncFormatter(lambda x, _: vn(x, 1)))
axes[2].text(thr + 0.01, 1.5, 'vùng mua', fontsize=8, color=C[2], va='top')
fig.tight_layout(); fig.savefig(OUT / 'fig_model_scatter.png'); plt.close(fig)

print('figures ->', OUT)
