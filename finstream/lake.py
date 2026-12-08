"""Resumable, verified promotion of the whole dataset into the object-store lake.

Bronze: every immutable raw archive (sha256 checked before upload, object size checked after) plus an Iceberg
inventory table. Silver: every validated Parquet file registered in one Iceberg table per kind; the committed
Iceberg record count must equal the validated row count written by ``prepare``. Uploads run in parallel and are
checkpointed per object, so an interrupted load resumes without re-uploading.
"""
from concurrent.futures import ThreadPoolExecutor, as_completed
import json
from pathlib import Path
import shutil
import threading
import time

import pyarrow as pa
import pyarrow.parquet as pq

from .download import digest
from .services import catalog, catalog_dir, init_s3

KINDS = ('export','mentions','gkg','trades')


def silver_path(spec):
    return f"silver/{spec['kind']}/{Path(spec['extracted_path']).stem}.parquet"


def valid_rows(root):
    """Validated row count per Silver file from prepare.jsonl (last record per file wins)."""
    rows = {}
    path = Path(root)/'prepare.jsonl'
    if path.exists():
        for line in path.read_text().splitlines():
            if line.strip():
                r = json.loads(line)
                rows[r['file']] = r['valid_rows']
    return rows


def lake_load(root='data', limit_files=0, workers=8, verify_sha=True):
    root = Path(root)
    manifest = json.loads((root/'manifest.json').read_text())
    fs = init_s3()
    cat = catalog()
    cat.create_namespace_if_not_exists('bronze'); cat.create_namespace_if_not_exists('silver')
    entries = manifest['files'][:limit_files] if limit_files else manifest['files']
    prefix = 'finstream/'+manifest['dataset_id']+'/'
    checkpoint = catalog_dir()/f"lake_upload_{manifest['manifest_sha256'][:12]}.json"
    done = set(json.loads(checkpoint.read_text())) if checkpoint.exists() else set()
    lock = threading.Lock()
    started = time.monotonic()
    uploaded_bytes = [0]

    def upload(relative, size, sha=None):
        local = root/relative
        if local.stat().st_size != size:
            raise RuntimeError(f'{relative}: local size {local.stat().st_size} != manifest {size}')
        if sha and verify_sha and digest(local) != sha:
            raise RuntimeError(f'{relative}: sha256 differs from manifest')
        destination = prefix+relative
        info = fs.get_file_info(destination)
        if info.type.name == 'NotFound' or info.size != size:
            with local.open('rb') as inp, fs.open_output_stream(destination) as out:
                shutil.copyfileobj(inp, out, 8*1024*1024)
            if fs.get_file_info(destination).size != size:
                raise RuntimeError(f'{relative}: object size differs after upload')
            with lock:
                uploaded_bytes[0] += size
        with lock:
            done.add(relative)
            checkpoint.write_text(json.dumps(sorted(done)))
        return relative

    tasks = []
    for spec in entries:
        if spec['path'] not in done:
            tasks.append((spec['path'], spec['zip_bytes'], spec['sha256']))
        silver = silver_path(spec)
        if silver not in done:
            if not (root/silver).exists():
                raise RuntimeError(f'{silver} missing: run finstream prepare first')
            tasks.append((silver, (root/silver).stat().st_size, None))
    with ThreadPoolExecutor(max_workers=workers) as pool:
        futures = [pool.submit(upload, *t) for t in tasks]
        for i, future in enumerate(as_completed(futures), 1):
            future.result()
            if i % 100 == 0 or i == len(futures):
                elapsed = time.monotonic()-started
                print(f'lake upload {i}/{len(futures)} objects, {uploaded_bytes[0]/1e9:.2f} GB, '
                      f'{uploaded_bytes[0]/1e6/max(elapsed,1e-9):.1f} MB/s', flush=True)

    expected_rows = valid_rows(root)
    silver_report = {}
    for kind in KINDS:
        specs = [r for r in entries if r['kind']==kind]
        if not specs:
            continue
        schema = pq.read_schema(root/silver_path(specs[0]))
        table = cat.create_table_if_not_exists(f'silver.{kind}', schema=schema)
        existing = {f.file.file_path for f in table.scan().plan_files()}
        paths = ['s3://'+prefix+silver_path(r) for r in specs]
        new = [p for p in paths if p not in existing]
        for i in range(0, len(new), 500):
            table.add_files(new[i:i+500])
        table = cat.load_table(f'silver.{kind}')
        files = list(table.scan().plan_files())
        registered = {f.file.file_path for f in files}
        iceberg_rows = sum(f.file.record_count for f in files if f.file.file_path in set(paths))
        expected = sum(expected_rows.get(r['path'], 0) for r in specs) if expected_rows else None
        silver_report[kind] = {'files':len(specs),'registered_files':len(registered & set(paths)),
                               'iceberg_rows':iceberg_rows,'validated_rows':expected,
                               'status':'PASS' if len(registered & set(paths))==len(specs) and (expected is None or expected==iceberg_rows) else 'FAIL'}
    schema = pa.schema([('file_id',pa.string()),('kind',pa.string()),('source',pa.string()),('url',pa.string()),
                        ('sha256',pa.string()),('expanded_sha256',pa.string()),('rows',pa.int64()),
                        ('zip_bytes',pa.int64()),('expanded_bytes',pa.int64()),('object',pa.string())])
    inventory = cat.create_table_if_not_exists('bronze.raw_files', schema=schema)
    rows = [{'file_id':r['path'],'kind':r['kind'],'source':r['source'],'url':r['url'],'sha256':r['sha256'],
             'expanded_sha256':r['expanded_sha256'],'rows':r['rows'],'zip_bytes':r['zip_bytes'],
             'expanded_bytes':r['expanded_bytes'],'object':'s3://'+prefix+r['path']} for r in entries]
    # The inventory is replaced atomically; raw object keys remain immutable.
    inventory.overwrite(pa.Table.from_pylist(rows, schema=schema))
    report = {'dataset_hash':manifest['manifest_sha256'],'files':len(entries),'complete':not limit_files,
              'raw_objects':sum(1 for r in entries if r['path'] in done),'silver_objects':sum(1 for r in entries if silver_path(r) in done),
              'raw_bytes':sum(r['zip_bytes'] for r in entries),'silver_bytes':sum((root/silver_path(r)).stat().st_size for r in entries),
              'uploaded_bytes_this_run':uploaded_bytes[0],'seconds':time.monotonic()-started,'workers':workers,
              'sha256_verified':verify_sha,'silver':silver_report,
              'status':'PASS' if all(v['status']=='PASS' for v in silver_report.values()) else 'FAIL'}
    Path('artifacts').mkdir(exist_ok=True)
    Path('artifacts/lake_load.json').write_text(json.dumps(report, indent=2))
    return report
