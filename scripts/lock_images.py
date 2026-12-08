import json
from pathlib import Path
import subprocess

config=json.loads(subprocess.check_output(['docker','compose','--profile','ui','--profile','monitor','config','--format','json'],text=True))
rows=[]
for name,spec in config['services'].items():
    image=spec.get('image')
    if not image:
        continue
    result=subprocess.run(['docker','image','inspect',image],capture_output=True,text=True)
    if result.returncode:
        rows.append({'service':name,'image':image,'status':'not_built_or_pulled'})
    else:
        d=json.loads(result.stdout)[0]
        rows.append({'service':name,'image':image,'id':d['Id'],'digests':d.get('RepoDigests',[]),'architecture':d['Architecture']})
Path('artifacts/image-lock.json').write_text(json.dumps(rows,indent=2))
