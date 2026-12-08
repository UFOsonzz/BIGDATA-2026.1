"""Resumable promotion of immutable raw/Silver files into the object-store lake."""
import json
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from .services import catalog,init_s3


def lake_load(root='data',limit_files=0):
    root=Path(root);manifest=json.loads((root/'manifest.json').read_text())
    fs=init_s3();cat=catalog();cat.create_namespace_if_not_exists('bronze');cat.create_namespace_if_not_exists('silver')
    entries=manifest['files'][:limit_files] if limit_files else manifest['files']
    checkpoints=root/'lake_upload.json'
    done=set(json.loads(checkpoints.read_text())) if checkpoints.exists() else set()
    for i,spec in enumerate(entries):
        for relative in [spec['path'],f"silver/{spec['kind']}/{Path(spec['extracted_path']).stem}.parquet"]:
            if relative in done:
                continue
            destination='finstream/'+manifest['dataset_id']+'/'+relative
            with (root/relative).open('rb') as inp,fs.open_output_stream(destination) as out:
                import shutil
                shutil.copyfileobj(inp,out,4*1024*1024)
            done.add(relative);checkpoints.write_text(json.dumps(sorted(done)))
        if i%50==0:
            print(f'Lake upload {i+1}/{len(entries)}',flush=True)
    for kind in ('export','mentions','gkg','trades'):
        specs=[r for r in entries if r['kind']==kind]
        if not specs:
            continue
        schema=pq.read_schema(root/f"silver/{kind}/{Path(specs[0]['extracted_path']).stem}.parquet")
        table=cat.create_table_if_not_exists(f'silver.{kind}',schema=schema)
        existing={f.data_file.file_path for f in table.scan().plan_files()}
        paths=[f"s3://finstream/{manifest['dataset_id']}/silver/{kind}/{Path(r['extracted_path']).stem}.parquet" for r in specs]
        new=[p for p in paths if p not in existing]
        if new:
            table.add_files(new)
    schema=pa.schema([('file_id',pa.string()),('source',pa.string()),('url',pa.string()),('sha256',pa.string()),('expanded_sha256',pa.string()),('rows',pa.int64()),('size',pa.int64())])
    files=cat.create_table_if_not_exists('bronze.raw_files',schema=schema)
    rows=[{'file_id':r['path'],'source':r['source'],'url':r['url'],'sha256':r['sha256'],
           'expanded_sha256':r['expanded_sha256'],'rows':r['rows'],'size':r['expanded_bytes']} for r in entries]
    # Replace the dataset inventory atomically; raw object keys remain immutable.
    files.overwrite(pa.Table.from_pylist(rows,schema=schema))
    report={'dataset_hash':manifest['manifest_sha256'],'files':len(entries),'complete':not limit_files,
            'raw_objects':len(entries),'silver_objects':len(entries)}
    Path('artifacts/lake_load.json').write_text(json.dumps(report,indent=2))
    return report
