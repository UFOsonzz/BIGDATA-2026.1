"""Small source/evidence handoff. Dataset is transferred separately with its manifest."""
import hashlib
import os
from pathlib import Path
import zipfile

root=Path('.').resolve()
exclude={'.venv','.tools','data','.git','results','__pycache__','.pytest_cache','.ruff_cache','target','.tmp'}
output=root/'FinStream_Source.zip'
with zipfile.ZipFile(output,'w',compression=zipfile.ZIP_DEFLATED) as z:
    for directory,dirs,files in os.walk(root):
        dirs[:]=sorted(d for d in dirs if d not in exclude and not d.endswith('.egg-info'))
        for filename in sorted(files):
            p=Path(directory)/filename
            rel=p.relative_to(root)
            if p.is_symlink() or p.name=='.env' or p==output:
                continue
            if rel.parts[0]=='artifacts' and p.suffix not in ('.json','.csv','.pdf','.pptx','.html','.png') and p.name!='tests-final.log':
                continue
            z.write(p,rel)
    selected={'summary.json','verdict.json','online_verdict.json','input.json','manifest.json','offsets.json','checkpoints.json','metrics.json','report.json','report.html','summary.csv','aggregates.csv','aggregates.json'}
    for suite in ['suite_bf667b04a268','suite_4355e97dfd0f']:
        for p in sorted((root/'results'/suite).rglob('*')):
            if p.is_file() and p.name in selected:
                z.write(p,p.relative_to(root))
    if (root/'data/manifest.json').exists():
        z.write(root/'data/manifest.json','manifests/data_manifest.json')
    if (root/'data/silver_manifest.json').exists():
        z.write(root/'data/silver_manifest.json','manifests/silver_manifest.json')
with zipfile.ZipFile(output) as z:
    assert z.testzip() is None
print(output,output.stat().st_size,hashlib.sha256(output.read_bytes()).hexdigest())
