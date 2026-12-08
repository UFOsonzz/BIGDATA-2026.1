"""Service clients. Defaults bind to localhost; containers override endpoints."""
import json
import os
from pathlib import Path
import re
import time

import requests


def load_env():
    p = Path('.env')
    if p.exists():
        for line in p.read_text().splitlines():
            if line and not line.startswith('#') and '=' in line:
                k, v = line.split('=', 1)
                os.environ.setdefault(k, v)


load_env()


def namespace(run_id):
    if not re.fullmatch('[a-z0-9_]{1,80}', run_id):
        raise ValueError('Unsafe run identifier')
    return 'bench_' + run_id


def ch(query, payload=None):
    body=query if payload is None else query+'\n'+payload
    response = requests.post(os.getenv('CLICKHOUSE_URL', 'http://localhost:8123'),
                             data=body.encode('utf-8'),
                             auth=('finstream', os.environ['CLICKHOUSE_PASSWORD']), timeout=int(os.getenv('CLICKHOUSE_TIMEOUT_S','600')))
    if not response.ok:
        raise RuntimeError(f'ClickHouse HTTP {response.status_code}: {response.text[:2000]}')
    return response.text


def init_ch(run_id):
    db = namespace(run_id)
    ch(f'CREATE DATABASE IF NOT EXISTS {db}')
    ch(f'''CREATE TABLE IF NOT EXISTS {db}.outputs (
      metric String, dimension String, window_minutes Int64, window_end Int64,
      count Int64, sources Int64, open Float64, high Float64, low Float64, close Float64,
      volume Float64, buy_volume Float64, sell_volume Float64,
      version UInt64, is_final Bool, max_producer_ms Int64, emit_ms Int64,
      inserted_at DateTime64(6) DEFAULT now64(6)
    ) ENGINE=ReplacingMergeTree(version)
      PARTITION BY toDate(fromUnixTimestamp64Micro(window_end))
      ORDER BY (metric,dimension,window_minutes,window_end)''')
    ch(f'''CREATE TABLE IF NOT EXISTS {db}.attempts (
      partition Int32, offset Int64, batch String, attempt UInt32 DEFAULT 1, attempted_at DateTime64(6) DEFAULT now64(6)
    ) ENGINE=MergeTree ORDER BY (partition,offset,batch)''')
    return db


def init_s3():
    import pyarrow.fs as fs
    endpoint = os.getenv('S3_ENDPOINT','http://localhost:9000')
    filesystem = fs.S3FileSystem(access_key=os.environ['MINIO_ROOT_USER'],
                                secret_key=os.environ['MINIO_ROOT_PASSWORD'],
                                endpoint_override=endpoint, scheme=endpoint.split(':')[0],
                                allow_bucket_creation=True)
    filesystem.create_dir('finstream')
    return filesystem


def catalog_dir():
    """Iceberg SQL catalog + lake-load checkpoint. They belong to one object store, so a cluster sets its own."""
    root = Path(os.getenv('FINSTREAM_CATALOG_DIR') or Path(os.getenv('FINSTREAM_DATA','data'))/'catalog').resolve()
    root.mkdir(parents=True, exist_ok=True)
    return root


def catalog():
    from pyiceberg.catalog import load_catalog
    root = catalog_dir()
    return load_catalog('finstream', type='sql', uri=f'sqlite:///{root}/catalog.db',
                        warehouse='s3://finstream/warehouse',
                        **{'s3.endpoint':os.getenv('S3_ENDPOINT','http://localhost:9000'),
                           's3.access-key-id':os.environ['MINIO_ROOT_USER'],
                           's3.secret-access-key':os.environ['MINIO_ROOT_PASSWORD'],
                           's3.region':'us-east-1','s3.force-virtual-addressing':'false'})


def wait_health(timeout=240):
    until = time.monotonic() + timeout
    errors = []
    while time.monotonic() < until:
        try:
            ch('SELECT 1')
            init_s3()
            url = os.getenv('FLINK_URL','http://localhost:8081')
            data = requests.get(url+'/overview',timeout=5).json()
            if data.get('taskmanagers',0) < 1:
                raise RuntimeError('No Flink TaskManager registered')
            return
        except Exception as e:
            errors.append(str(e))
            time.sleep(3)
    raise RuntimeError('Stack did not become healthy: '+errors[-1])
