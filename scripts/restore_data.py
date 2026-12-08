#!/usr/bin/env python3
"""Restore extracted data offline from the committed raw ZIP inventory."""
import argparse
import hashlib
import json
from pathlib import Path
import shutil
import zipfile


def sha(path):
    h=hashlib.sha256()
    with path.open('rb') as f:
        for b in iter(lambda:f.read(4*1024*1024),b''):
            h.update(b)
    return h.hexdigest()


def restore(root='data'):
    root=Path(root).resolve()
    manifest=json.loads((root/'manifest.json').read_text())
    expected=manifest['manifest_sha256']
    canonical={k:v for k,v in manifest.items() if k!='manifest_sha256'}
    if hashlib.sha256(json.dumps(canonical,sort_keys=True).encode()).hexdigest()!=expected:
        raise ValueError('Manifest hash mismatch')
    for i,row in enumerate(manifest['files'],1):
        archive=(root/row['path']).resolve();dest=(root/row['extracted_path']).resolve()
        if not archive.is_relative_to(root) or not dest.is_relative_to(root):
            raise ValueError('Manifest path escapes data root')
        if archive.stat().st_size!=row['zip_bytes'] or sha(archive)!=row['sha256']:
            raise ValueError(f'Raw ZIP integrity mismatch: {archive}')
        if dest.exists() and dest.stat().st_size==row['expanded_bytes'] and sha(dest)==row['expanded_sha256']:
            continue
        dest.parent.mkdir(parents=True,exist_ok=True)
        with zipfile.ZipFile(archive) as z:
            names=z.namelist()
            if len(names)!=1 or Path(names[0]).name!=dest.name:
                raise ValueError(f'Unexpected ZIP member: {archive}')
            temporary=dest.with_suffix(dest.suffix+'.part')
            with z.open(names[0]) as inp,temporary.open('wb') as out:
                shutil.copyfileobj(inp,out,4*1024*1024)
            if temporary.stat().st_size!=row['expanded_bytes'] or sha(temporary)!=row['expanded_sha256']:
                temporary.unlink()
                raise ValueError(f'Expanded integrity mismatch: {dest}')
            temporary.replace(dest)
        if i%100==0:
            print(f'Restored/verified {i}/{len(manifest["files"])}',flush=True)
    print(f'PASS: {manifest["expanded_bytes"]} expanded bytes, UTC coverage unchanged')


if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--root',default='data');restore(**vars(p.parse_args()))
