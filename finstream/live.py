"""Optional real GDELT polling collector, with the same immutable acquisition/parsing code."""
import datetime as dt
import hashlib
import json
from pathlib import Path
import time
import urllib.request

from .download import acquire
from .prepare import prepare,connection,sqlstr
from .replay import publish,create_topics


def live(root='data/live',topic='fs_live',partitions=8,interval=60,once=False):
    root=Path(root);root.mkdir(parents=True,exist_ok=True)
    # Existing topics are preserved; raw source topics must not be recreated during restart.
    try:
        create_topics(topic,partitions)
    except Exception as e:
        if 'TOPIC_ALREADY_EXISTS' not in str(e):
            raise
    state_file=root/'published.json'
    published=set(json.loads(state_file.read_text())) if state_file.exists() else set()
    while True:
        with urllib.request.urlopen('https://data.gdeltproject.org/gdeltv2/lastupdate.txt',timeout=30) as response:
            entries=[line.decode().split() for line in response if line.strip()]
        files=[]
        slots=set()
        for size,checksum,url in entries:
            name=url.rsplit('/',1)[1]
            slot=name[:14];kind=name.split('.')[1]
            slots.add(slot)
            if name in published:
                continue
            spec={'source':'gdelt','kind':kind,'day':dt.datetime.strptime(slot[:8],'%Y%m%d').date().isoformat(),
                  'slot':slot,'url':url.replace('http:','https:'),'checksum':checksum,'expected_zip_bytes':int(size)}
            files.append(acquire(spec,root))
        if files:
            manifest={'files':files,'manifest_sha256':hashlib.sha256(json.dumps(files,sort_keys=True).encode()).hexdigest()}
            (root/'manifest.json').write_text(json.dumps(manifest,indent=2))
            prepare(root,limit_files=len(files))
            con=connection()
            paths=[str(root/'silver'/r['kind']/(Path(r['extracted_path']).stem+'.parquet')) for r in files]
            strings='['+','.join(sqlstr(p) for p in paths)+']'
            replay_path=root/'new.parquet'
            con.execute(f'''COPY (SELECT *,row_number() OVER(ORDER BY available_us,kind,id)-1 seq,0::BIGINT producer_ms
              FROM read_parquet({strings},union_by_name=true)) TO {sqlstr(replay_path)} (FORMAT PARQUET)''')
            con.close()
            result=publish(replay_path,topic,partitions,root/'latest_journal.jsonl')
            published.update(Path(r['path']).name for r in files)
            state_file.write_text(json.dumps(sorted(published),indent=2))
            print(json.dumps({'utc':dt.datetime.now(dt.timezone.utc).isoformat(),'slots':sorted(slots),'published':result}),flush=True)
        if once:
            return
        time.sleep(interval)
