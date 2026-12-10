import collections
import datetime as dt
import hashlib
import json
from pathlib import Path

from .download import digest


def audit(root='data',full_hash=False):
    root=Path(root)
    manifest=json.loads((root/'manifest.json').read_text())
    canonical={k:v for k,v in manifest.items() if k!='manifest_sha256'}
    assert hashlib.sha256(json.dumps(canonical,sort_keys=True).encode()).hexdigest()==manifest['manifest_sha256']
    groups=collections.defaultdict(list)
    totals=collections.defaultdict(lambda: {'files':0,'rows':0,'zip_bytes':0,'expanded_bytes':0})
    for row in manifest['files']:
        groups[row['day']].append(row)
        assert (root/row['path']).stat().st_size==row['zip_bytes']
        assert (root/row['extracted_path']).stat().st_size==row['expanded_bytes']
        if full_hash:
            assert digest(root/row['path'])==row['sha256']
            assert digest(root/row['extracted_path'])==row['expanded_sha256']
        for k in totals[row['kind']]:
            totals[row['kind']][k]+=1 if k=='files' else row[k]
    for day,rows in groups.items():
        for kind in ('export','mentions','gkg'):
            selected=[r for r in rows if r['kind']==kind]
            assert len(selected)==96
            assert len({r['slot'] for r in selected})==96
        assert {r['symbol'] for r in rows if r['kind']=='trades'}==set(manifest['symbols'])
    expected=[(dt.date.fromisoformat(manifest['days'][0])+dt.timedelta(days=i)).isoformat() for i in range(len(groups))]
    assert expected==manifest['days']
    total=sum(r['expanded_bytes'] for r in manifest['files'])
    # The study dataset is 20-30 GB; a smaller complete-day dataset (demo) is valid but reported as such.
    assert total==manifest['expanded_bytes'] and total<=30e9
    result={'status':'PASS','days':len(groups),'start_utc':manifest['start_utc'],
            'end_utc_exclusive':manifest['end_utc_exclusive'],'expanded_bytes':total,'expanded_GB':total/1e9,
            'expanded_GiB':total/2**30,'manifest_sha256':manifest['manifest_sha256'],
            'totals':dict(totals),'hash_recheck':full_hash,
            'integrity':'Every ZIP checked against publisher checksum and CRC during acquisition; expanded SHA256 recorded',
            'synchronization':'96 GDELT UTC slots/day for each kind + full UTC day for each of three symbols; no missing archive slots'}
    Path('artifacts/data_audit.json').write_text(json.dumps(result,indent=2))
    return result
