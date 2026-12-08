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
ax.set_xticks(x,labels);ax.set_ylabel('Decimal GB');ax.set_title('Synchronized dataset: 1–11 June 2025 UTC');ax.legend();fig.tight_layout();fig.savefig(out/'dataset_sizes.png',dpi=160);plt.close(fig)
rows=[json.loads(p.read_text()) for p in Path('results').glob('suite_*/*/summary.json')]
passed=[r for r in rows if r['status']=='PASS']
if passed:
 fig,ax=plt.subplots(figsize=(9,4.3));bars=ax.barh([r['run_id'] for r in passed],[r['bounded_records_per_s'] for r in passed]);ax.set_xlabel('Input records/s over complete bounded run');ax.set_title('Local bounded replay — not sustained capacity');ax.bar_label(bars,fmt='%.1f');fig.tight_layout();fig.savefig(out/'bounded_throughput.png',dpi=160);plt.close(fig)
metrics_path=Path('artifacts/research/model_metrics.json')
if metrics_path.exists():
 metrics=json.loads(metrics_path.read_text());models=['M0','M1','M2','M3'];fig,ax=plt.subplots(figsize=(8,4.3));x=np.arange(3)
 for j,model in enumerate(models):
  vals=[next(r['mae'] for r in metrics if r.get('model')==model and r.get('asset')==a and r.get('horizon')==15 and r.get('target')=='target_return') for a in ['BTCUSDT','ETHUSDT','SOLUSDT']]
  ax.bar(x+(j-1.5)*.2,vals,.2,label=model)
 ax.set_xticks(x,['BTCUSDT','ETHUSDT','SOLUSDT']);ax.set_ylabel('15m log-return MAE');ax.set_title('Chronological held-out model comparison');ax.legend();fig.tight_layout();fig.savefig(out/'model_mae.png',dpi=160);plt.close(fig)
print(out)
