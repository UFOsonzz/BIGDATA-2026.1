import json
from pathlib import Path
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
import numpy as np

out=Path('artifacts/plots');out.mkdir(exist_ok=True)
audit=json.loads(Path('artifacts/data_audit.json').read_text())
labels=list(audit['totals']);x=np.arange(len(labels))
fig,ax=plt.subplots(figsize=(8,4.3))
ax.bar(x-.18,[audit['totals'][k]['zip_bytes']/1e9 for k in labels],.36,label='ZIP')
ax.bar(x+.18,[audit['totals'][k]['expanded_bytes']/1e9 for k in labels],.36,label='Expanded')
ax.set_xticks(x,labels);ax.set_ylabel('Decimal GB');ax.set_title(f"Synchronized dataset: {audit['start_utc'][:10]} to {audit['end_utc_exclusive'][:10]} (exclusive), {audit['days']} UTC days");ax.legend();fig.tight_layout();fig.savefig(out/'dataset_sizes.png',dpi=160);plt.close(fig)
reports=sorted(Path('results').glob('suite_*/report.json'),key=lambda p:p.stat().st_mtime)
if reports:
 report=json.loads(reports[-1].read_text())
 scale=sorted([a for a in report['aggregates'] if a.get('phase')=='scale' and a['bounded_records_per_s']['median']],key=lambda a:a['workers'])
 if scale:
  metric='steady_records_per_s' if all(a['steady_records_per_s']['median'] for a in scale) else 'bounded_records_per_s'
  w=[a['workers'] for a in scale];m=[a[metric]['median'] for a in scale]
  lo=[a[metric]['median']-a[metric]['min'] for a in scale];hi=[a[metric]['max']-a[metric]['median'] for a in scale]
  fig,(ax,bx)=plt.subplots(1,2,figsize=(10,4.2))
  ax.errorbar(w,m,yerr=[lo,hi],marker='o',capsize=4);ax.plot(w,[m[0]*x/w[0] for x in w],'--',color='grey',label='linear')
  ax.set_xlabel('TaskManagers (dedicated nodes)');ax.set_ylabel('input records/s ('+metric.split('_')[0]+')');ax.set_title('Scale-out throughput (median, min–max)');ax.legend()
  bx.plot(w,[a.get('efficiency',1) for a in scale],marker='o');bx.set_ylim(0,1.15);bx.set_xlabel('TaskManagers');bx.set_ylabel('parallel efficiency');bx.set_title('Efficiency vs 1 worker')
  fig.tight_layout();fig.savefig(out/'scale_out.png',dpi=160);plt.close(fig)
 rate=[a for a in report['aggregates'] if a.get('phase')=='rate' and a['kafka_lag_p95']['median'] is not None]
 if rate:
  fig,ax=plt.subplots(figsize=(8,4.2));bars=ax.bar([a['group'] for a in rate],[a['kafka_lag_p95']['median'] for a in rate])
  ax.set_ylabel('Kafka lag p95 (records)');ax.set_title('Lag under rate-limited producer');ax.bar_label(bars,fmt='%.0f');fig.tight_layout();fig.savefig(out/'rate_lag.png',dpi=160);plt.close(fig)
metrics_path=Path('artifacts/research/model_metrics.json')
if metrics_path.exists():
 metrics=json.loads(metrics_path.read_text());models=['M0','M1','M2','M3'];fig,ax=plt.subplots(figsize=(8,4.3));x=np.arange(3)
 for j,model in enumerate(models):
  vals=[next(r['mae'] for r in metrics if r.get('model')==model and r.get('asset')==a and r.get('horizon')==15 and r.get('target')=='target_return') for a in ['BTCUSDT','ETHUSDT','SOLUSDT']]
  ax.bar(x+(j-1.5)*.2,vals,.2,label=model)
 ax.set_xticks(x,['BTCUSDT','ETHUSDT','SOLUSDT']);ax.set_ylabel('15m log-return MAE');ax.set_title('Chronological held-out model comparison');ax.legend();fig.tight_layout();fig.savefig(out/'model_mae.png',dpi=160);plt.close(fig)
print(out)
