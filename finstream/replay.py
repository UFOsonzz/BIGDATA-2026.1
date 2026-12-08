import datetime as dt
import hashlib
import json
import os
from pathlib import Path
import time

from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic

from .prepare import connection, sqlstr, register


def make_slice(root, out, minutes=60, per_minute=20, per_slot=20, start=None):
    root, out = Path(root), Path(out)
    manifest = json.loads((root/'manifest.json').read_text())
    begin = int(dt.datetime.fromisoformat(start or manifest['start_utc']).timestamp()*1e6)
    end = begin+minutes*60_000000
    con = connection()
    register(con, root)
    queries = []
    for kind in ('export','mentions','gkg','trades'):
        partition = 'symbol,event_us//60000000' if kind=='trades' else 'event_us'
        limit = per_minute if kind=='trades' else per_slot
        queries.append(f'''SELECT * EXCLUDE(rn) FROM (SELECT *,row_number() OVER(
          PARTITION BY {partition} ORDER BY id) rn FROM {kind}
          WHERE event_us>={begin} AND available_us<={end}) WHERE rn<={int(limit)}''')
    # Stable order drives both replay and the independent oracle input.
    con.execute(f'''COPY (SELECT *,row_number() OVER(ORDER BY available_us,kind,id)-1 seq,
      0::BIGINT producer_ms FROM ({' UNION ALL '.join(queries)})
      ORDER BY available_us,kind,id) TO {sqlstr(out)} (FORMAT PARQUET,COMPRESSION ZSTD)''')
    result = {'dataset_hash':manifest['manifest_sha256'],'start_us':begin,'cutoff_us':end,
              'minutes':minutes,'trades_per_symbol_minute':per_minute,'news_per_kind_slot':per_slot,
              'input_rows':con.execute(f'SELECT count(*) FROM read_parquet({sqlstr(out)})').fetchone()[0],
              'input_sha256':__import__('finstream.download',fromlist=['digest']).digest(out),
              'protocol':'real-data deterministic sample; bounded run, no sustained capacity claim'}
    con.close()
    out.with_suffix('.json').write_text(json.dumps(result,indent=2))
    return result


def create_topics(topic, partitions):
    admin = AdminClient({'broker.address.family':'v4','bootstrap.servers':os.getenv('KAFKA_BOOTSTRAP','127.0.0.1:19092')})
    cfg = {'retention.ms':'-1','retention.bytes':'-1','cleanup.policy':'delete'}
    topics = [NewTopic(topic,partitions,1,config=cfg),NewTopic(topic+'_out',partitions,1,config=cfg),
              NewTopic(topic+'_out_late',partitions,1,config=cfg),NewTopic(topic+'_out_research',partitions,1,config=cfg)]
    for _, future in admin.create_topics(topics).items():
        future.result(60)


def plan_counts(replay_path, partitions):
    con = connection()
    counts = [0]*partitions
    for batch in con.execute(f'SELECT kind,id FROM read_parquet({sqlstr(replay_path)})').fetch_record_batch(8192):
        for row in batch.to_pylist():
            p = int.from_bytes(hashlib.sha256((row['kind']+'|'+row['id']).encode()).digest()[:8],'big')%partitions
            counts[p] += 1
    con.close()
    return counts


def publish(replay_path, topic, partitions, journal, speed=0, stop=None):
    producer = Producer({'bootstrap.servers':os.getenv('KAFKA_BOOTSTRAP','127.0.0.1:19092'),
                         'broker.address.family':'v4','enable.idempotence':True,'compression.type':'lz4','linger.ms':5,
                         'queue.buffering.max.kbytes':65536})
    con = connection()
    rows = con.execute(f'SELECT * FROM read_parquet({sqlstr(replay_path)}) ORDER BY seq').fetch_record_batch(4096)
    clock_start = time.monotonic()
    first = None
    counts = [0]*partitions
    errors = []
    def ack(err,msg):
        if err:
            errors.append(str(err))
    with Path(journal).open('w') as log:
        for batch in rows:
            for row in batch.to_pylist():
                if stop and stop.is_set():
                    raise RuntimeError('Replay interrupted')
                if first is None:
                    first = row['available_us']
                if speed:
                    target = (row['available_us']-first)/1e6/speed
                    while time.monotonic()-clock_start < target:
                        time.sleep(min(0.05,target-(time.monotonic()-clock_start)))
                key = (row['kind']+'|'+row['id']).encode()
                p = int.from_bytes(hashlib.sha256(key).digest()[:8],'big')%partitions
                row['producer_ms'] = time.time_ns()//1000000
                while True:
                    try:
                        producer.produce(topic, key=key, value=json.dumps(row,allow_nan=False).encode(), partition=p, on_delivery=ack)
                        break
                    except BufferError:
                        producer.poll(0.1)
                producer.poll(0)
                counts[p]+=1
                log.write(json.dumps({'seq':row['seq'],'partition':p,'offset':counts[p]-1,
                                      'producer_ms':row['producer_ms'],'available_us':row['available_us']})+'\n')
        remaining = producer.flush(120)
    con.close()
    if remaining or errors:
        raise RuntimeError(f'Producer delivery failure: pending={remaining} errors={errors[:3]}')
    return {'counts':counts,'acknowledged':sum(counts),'seconds':time.monotonic()-clock_start}
