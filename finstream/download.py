"""Daily atomic acquisition. Never truncate a day to meet the size target."""
from __future__ import annotations

import concurrent.futures as cf
import datetime as dt
import hashlib
import json
import os
from pathlib import Path
import shutil
import time
import urllib.request
import zipfile

UTC = dt.timezone.utc
SYMBOLS = ("BTCUSDT", "ETHUSDT", "SOLUSDT")
KINDS = ("export.CSV", "mentions.CSV", "gkg.csv")


def fetch(url: str, target: Path, attempts: int = 6):
    target.parent.mkdir(parents=True, exist_ok=True)
    for attempt in range(attempts):
        try:
            with urllib.request.urlopen(url, timeout=90) as response, target.with_suffix(target.suffix + '.part').open('wb') as out:
                shutil.copyfileobj(response, out, 1024 * 1024)
            os.replace(target.with_suffix(target.suffix + '.part'), target)
            return
        except Exception:
            if attempt == attempts - 1:
                raise
            time.sleep(min(30, 2 ** attempt))


def digest(path: Path, algorithm='sha256'):
    h = hashlib.new(algorithm)
    with path.open('rb') as f:
        for block in iter(lambda: f.read(4 * 1024 * 1024), b''):
            h.update(block)
    return h.hexdigest()


def acquire(spec: dict, root: Path):
    path = root / 'raw' / spec['source'] / spec['url'].rsplit('/', 1)[1]
    done = path.with_suffix('.json')
    if done.exists():
        existing = json.loads(done.read_text())
        extracted = root / existing['extracted_path']
        if path.exists() and extracted.exists() and extracted.stat().st_size == existing['expanded_bytes']:
            return existing
    pilot = root / 'pilot' / path.name
    if not path.exists():
        path.parent.mkdir(parents=True, exist_ok=True)
        if pilot.exists():
            shutil.copyfile(pilot, path)
        else:
            fetch(spec['url'], path)
    expected = spec.get('checksum')
    algorithm = 'md5'
    if spec['source'] == 'binance':
        checksum_file = path.with_suffix('.zip.CHECKSUM')
        fetch(spec['url'] + '.CHECKSUM', checksum_file)
        expected = checksum_file.read_text().split()[0]
        algorithm = 'sha256'
    if expected and digest(path, algorithm) != expected:
        path.unlink()
        raise ValueError(f'Checksum mismatch: {path}')
    outdir = root / 'extracted' / spec['source']
    outdir.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(path) as archive:
        names = archive.infolist()
        if len(names) != 1 or Path(names[0].filename).name != names[0].filename:
            raise ValueError(f'Unexpected archive members: {path}')
        info = names[0]
        dest = outdir / info.filename
        row_count = 0
        first = last = b''
        sha = hashlib.sha256()
        # Streaming expansion verifies ZIP CRC and counts physical records without a second full scan.
        with archive.open(info) as inp, dest.with_suffix(dest.suffix + '.part').open('wb') as out:
            tail = b''
            for block in iter(lambda: inp.read(4 * 1024 * 1024), b''):
                out.write(block)
                sha.update(block)
                row_count += block.count(b'\n')
                if not first:
                    first = block.split(b'\n', 1)[0]
                tail = (tail + block)[-8192:]
            last = tail.rstrip(b'\r\n').split(b'\n')[-1]
            if tail and not tail.endswith(b'\n'):
                row_count += 1
        os.replace(dest.with_suffix(dest.suffix + '.part'), dest)
    result = {**spec, 'checksum_algorithm': algorithm, 'expected_checksum': expected,
              'sha256': digest(path), 'zip_bytes': path.stat().st_size,
              'expanded_bytes': dest.stat().st_size, 'rows': row_count,
              'expanded_sha256': sha.hexdigest(), 'path': str(path.relative_to(root)),
              'extracted_path': str(dest.relative_to(root))}
    if spec['source'] == 'binance':
        result['first_trade_us'] = int(first.split(b',')[4])
        result['last_trade_us'] = int(last.split(b',')[4])
        start = int(dt.datetime.fromisoformat(spec['day']).replace(tzinfo=UTC).timestamp() * 1e6)
        if not start <= result['first_trade_us'] <= result['last_trade_us'] < start + 86400_000000:
            raise ValueError(f'Trade timestamp outside UTC date: {path}')
    done.write_text(json.dumps(result, indent=2))
    return result


def master_index(root: Path, start: str, max_days: int):
    dest = root / 'masterfilelist.txt'
    if not dest.exists():
        fetch('https://data.gdeltproject.org/gdeltv2/masterfilelist.txt', dest)
    end = (dt.date.fromisoformat(start) + dt.timedelta(days=max_days)).strftime('%Y%m%d')
    begin = start.replace('-', '')
    index = {}
    with dest.open() as f:
        for line in f:
            fields = line.strip().split()
            if len(fields) != 3:
                continue
            size, checksum, url = fields
            filename = url.rsplit('/', 1)[1]
            if begin <= filename[:8] < end:
                index[filename] = (int(size), checksum, url.replace('http:', 'https:'))
    return index


def download(root='data', start='2025-06-01', target_gb=24.0, max_gb=30.0, max_days=40, workers=10):
    root = Path(root)
    root.mkdir(exist_ok=True, parents=True)
    index = master_index(root, start, max_days)
    all_rows = []
    days = []
    for offset in range(max_days):
        date = dt.date.fromisoformat(start) + dt.timedelta(days=offset)
        day = date.isoformat()
        specs = []
        for quarter in range(96):
            stamp = date.strftime('%Y%m%d') + f'{quarter // 4:02d}{quarter % 4 * 15:02d}00'
            for kind in KINDS:
                filename = f'{stamp}.{kind}.zip'
                if filename not in index:
                    raise ValueError(f'Missing GDELT slot {filename}; cannot claim synchronized coverage')
                size, checksum, url = index[filename]
                specs.append({'source': 'gdelt', 'kind': kind.split('.')[0], 'day': day,
                              'slot': stamp, 'url': url, 'checksum': checksum, 'expected_zip_bytes': size})
        for symbol in SYMBOLS:
            specs.append({'source': 'binance', 'kind': 'trades', 'symbol': symbol, 'day': day,
                          'url': f'https://data.binance.vision/data/spot/daily/trades/{symbol}/{symbol}-trades-{day}.zip'})
        with cf.ThreadPoolExecutor(max_workers=workers) as pool:
            pending = {pool.submit(acquire, spec, root): spec for spec in specs}
            daily = []
            for future in cf.as_completed(pending):
                row = future.result()
                if row.get('expected_zip_bytes', row['zip_bytes']) != row['zip_bytes']:
                    raise ValueError(f'Size mismatch: {row["url"]}')
                daily.append(row)
                if len(daily) % 48 == 0:
                    print(f'{day}: {len(daily)}/{len(specs)} archives validated', flush=True)
        # Include only complete UTC days in the committed dataset manifest.
        day_bytes = sum(r['expanded_bytes'] for r in daily)
        if sum(r['expanded_bytes'] for r in all_rows) + day_bytes > max_gb * 1e9:
            print(f'{day} staged but excluded: would exceed {max_gb} GB', flush=True)
            break
        all_rows.extend(daily)
        days.append(day)
        total = sum(r['expanded_bytes'] for r in all_rows)
        manifest = {'dataset_id': f'gdelt_binance_{start}_{day}', 'start_utc': start + 'T00:00:00Z',
                    'end_utc_exclusive': (date + dt.timedelta(days=1)).isoformat() + 'T00:00:00Z',
                    'days': days, 'symbols': list(SYMBOLS), 'files': sorted(all_rows, key=lambda r: r['path']),
                    'expanded_bytes': total, 'zip_bytes': sum(r['zip_bytes'] for r in all_rows),
                    'rows': sum(r['rows'] for r in all_rows), 'complete_slots_per_day': 96,
                    'size_unit': 'GB = 1000000000 bytes', 'news_publication_delay_s': 900}
        canonical = json.dumps(manifest, sort_keys=True).encode()
        manifest['manifest_sha256'] = hashlib.sha256(canonical).hexdigest()
        tmp = root / 'manifest.json.tmp'
        tmp.write_text(json.dumps(manifest, indent=2))
        tmp.replace(root / 'manifest.json')
        print(f'COMMITTED {day}: {total / 1e9:.3f} GB expanded, {manifest["zip_bytes"] / 1e9:.3f} GB ZIP', flush=True)
        if total >= target_gb * 1e9:
            break
    if not min(target_gb, 20) * 1e9 <= sum(r['expanded_bytes'] for r in all_rows) <= max_gb * 1e9:
        raise RuntimeError('Target size not reached; inspect complete-day manifest')
    return manifest


if __name__ == '__main__':
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument('--root', default='data')
    parser.add_argument('--start', default='2025-06-01')
    parser.add_argument('--target-gb', type=float, default=24)
    parser.add_argument('--workers', type=int, default=10)
    download(**vars(parser.parse_args()))
