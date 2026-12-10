"""Replay inputs, Kafka topics and the rate-controlled producer."""
import datetime as dt
import hashlib
import json
import os
from pathlib import Path
import threading
import time

from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

from .prepare import connection, sqlstr, register

KINDS = ('export','mentions','gkg','trades')


def bootstrap():
    return os.getenv('KAFKA_BOOTSTRAP','127.0.0.1:19092')


def admin():
    return AdminClient({'broker.address.family':'v4','bootstrap.servers':bootstrap()})


def parse_time(value):
    return int(dt.datetime.fromisoformat(value.replace('Z','+00:00')).timestamp()*1e6)


def slice_bounds(manifest, minutes=None, start=None, offset_minutes=0):
    """Return [begin, end) in microseconds. Defaults cover the whole manifest; nothing is tied to a day count."""
    dataset_start = parse_time(manifest['start_utc'])
    dataset_end = parse_time(manifest['end_utc_exclusive'])
    begin = parse_time(start) if start else dataset_start + int(offset_minutes or 0)*60_000000
    end = dataset_end if minutes is None else min(dataset_end, begin + int(minutes)*60_000000)
    if not dataset_start <= begin < end <= dataset_end:
        raise ValueError(f'Slice outside dataset: begin={begin} end={end}')
    return begin, end


def raw_bytes_per_row(manifest):
    """Average expanded source bytes per raw row for each kind (used to report raw-equivalent GB/s)."""
    totals = {}
    for row in manifest['files']:
        t = totals.setdefault(row['kind'], [0,0])
        t[0] += row['expanded_bytes']; t[1] += row['rows']
    return {k:(b/r if r else 0.) for k,(b,r) in totals.items()}


def make_slice(root, out, minutes=None, per_minute=None, per_slot=None, start=None, offset_minutes=0, trades_start=None):
    """Materialize the replay input in availability order.

    Without per_minute/per_slot every record in [begin, end) is kept (no sampling). With them, a deterministic
    sample keeps the first N trades per symbol-minute and N records per news kind and 15-minute slot. trades_start
    (ISO time) drops trades before it, so a long news history can precede a short market segment.
    """
    root, out = Path(root), Path(out)
    manifest = json.loads((root/'manifest.json').read_text())
    begin, end = slice_bounds(manifest, minutes, start, offset_minutes)
    con = connection()
    register(con, root)
    queries = []
    for kind in KINDS:
        limit = per_minute if kind=='trades' else per_slot
        where = f'event_us>={begin} AND available_us<={end}'
        if kind == 'trades' and trades_start:
            where += f' AND event_us>={parse_time(trades_start)}'
        if limit:
            partition = 'symbol,event_us//60000000' if kind=='trades' else 'event_us'
            queries.append(f'''SELECT * EXCLUDE(rn) FROM (SELECT *,row_number() OVER(
              PARTITION BY {partition} ORDER BY id) rn FROM {kind} WHERE {where}) WHERE rn<={int(limit)}''')
        else:
            queries.append(f'SELECT * FROM {kind} WHERE {where}')
    # Stable order drives both replay and the independent oracle input.
    con.execute(f'''COPY (SELECT *,row_number() OVER(ORDER BY available_us,kind,id)-1 seq,
      0::BIGINT producer_ms FROM ({' UNION ALL '.join(queries)})
      ORDER BY available_us,kind,id) TO {sqlstr(out)} (FORMAT PARQUET,COMPRESSION ZSTD,ROW_GROUP_SIZE 1000000)''')
    by_kind = dict(con.execute(f'SELECT kind,count(*) FROM read_parquet({sqlstr(out)}) GROUP BY kind').fetchall())
    con.close()
    per_row = raw_bytes_per_row(manifest)
    from .download import digest
    result = {'dataset_hash':manifest['manifest_sha256'],'start_us':begin,'cutoff_us':end,
              'minutes':(end-begin)//60_000000,'sampled':bool(per_minute or per_slot),
              'trades_per_symbol_minute':per_minute,'news_per_kind_slot':per_slot,'trades_start':trades_start,
              'input_rows':sum(by_kind.values()),'rows_by_kind':by_kind,
              'raw_bytes_estimate':int(sum(per_row.get(k,0)*n for k,n in by_kind.items())),
              'input_sha256':digest(out),
              'protocol':'deterministic real-data sample' if (per_minute or per_slot) else 'complete real data in range'}
    out.with_suffix('.json').write_text(json.dumps(result,indent=2))
    return result


def partition_of(key: bytes, partitions: int) -> int:
    return int.from_bytes(hashlib.sha256(key).digest()[:8],'big') % partitions


def plan_counts(replay_path, partitions):
    """Frozen per-partition stop offsets, cached beside the replay input."""
    cache = Path(str(replay_path)+f'.counts_p{partitions}.json')
    if cache.exists():
        return json.loads(cache.read_text())
    con = connection(ordered=True)
    counts = [0]*partitions
    reader = con.execute(f"SELECT kind||'|'||id k FROM read_parquet({sqlstr(replay_path)})").fetch_record_batch(200_000)
    for batch in reader:
        for key in batch.column(0).to_pylist():
            counts[partition_of(key.encode(),partitions)] += 1
    con.close()
    cache.write_text(json.dumps(counts))
    return counts


def topic_partitions(topic, wait_s=60):
    """Partition count of an existing topic. A fresh AdminClient may ask a broker whose metadata cache has not yet
    seen a just-created topic (UNKNOWN_TOPIC_OR_PART), so retry until it answers or wait_s passes."""
    client = admin()
    deadline = time.monotonic()+wait_s
    while True:
        meta = client.list_topics(topic, timeout=30).topics.get(topic)
        if meta is not None and meta.error is None and meta.partitions:
            return len(meta.partitions)
        if time.monotonic() > deadline:
            return None
        time.sleep(0.5)


def end_offsets(topic, partitions):
    c = Consumer({'bootstrap.servers':bootstrap(),'group.id':'finstream_offsets','broker.address.family':'v4','enable.auto.commit':False})
    try:
        return [c.get_watermark_offsets(TopicPartition(topic,p),timeout=30,cached=False)[1] for p in range(partitions)]
    finally:
        c.close()


def replication():
    return int(os.getenv('KAFKA_REPLICATION','1'))


def create_topics(names, partitions, config=None):
    cfg = {'retention.ms':'-1','retention.bytes':'-1','cleanup.policy':'delete',**(config or {})}
    rf = replication()
    if rf > 1:
        cfg.setdefault('min.insync.replicas', str(min(2, rf)))
    client = admin()   # must outlive the futures: a collected AdminClient aborts them with _DESTROY
    for _, future in client.create_topics([NewTopic(n,partitions,rf,config=cfg) for n in names]).items():
        future.result(60)
    # CreateTopics returns once the controller accepted it; wait until every partition has a leader so consumers
    # subscribing immediately afterwards do not see UNKNOWN_TOPIC_OR_PART.
    deadline = time.monotonic()+60
    while True:
        topics = client.list_topics(timeout=30).topics
        ready = all(n in topics and topics[n].error is None and len(topics[n].partitions) == partitions and
                    all(p.leader >= 0 for p in topics[n].partitions.values()) for n in names)
        if ready:
            return
        if time.monotonic() > deadline:
            raise RuntimeError(f'topics {names} have no leaders after 60 s')
        time.sleep(0.5)


def transient(error):
    """Consumer errors librdkafka recovers from by itself (metadata propagation, partition EOF)."""
    from confluent_kafka import KafkaError
    return error.code() in (KafkaError.UNKNOWN_TOPIC_OR_PART, KafkaError._UNKNOWN_TOPIC, KafkaError._PARTITION_EOF,
                            KafkaError._TRANSPORT, KafkaError.LEADER_NOT_AVAILABLE, KafkaError.NOT_LEADER_FOR_PARTITION)


def delete_topics(names):
    from confluent_kafka import KafkaException, KafkaError
    client = admin()   # keep the handle alive until every future has resolved
    for future in client.delete_topics(list(names)).values():
        try:
            future.result(120)
        except KafkaException as exc:
            if exc.args[0].code() != KafkaError.UNKNOWN_TOPIC_OR_PART:
                raise


def run_topics(output):
    return [output, output+'_late', output+'_research', output+'_latency']


class Progress:
    """Thread-safe producer counters, sampled by the monitor to compute offered rate and Kafka lag."""
    def __init__(self):
        self.lock = threading.Lock(); self.sent = 0; self.acked = 0; self.bytes = 0; self.started_ms = None; self.finished_ms = None

    def snapshot(self):
        with self.lock:
            return {'sent':self.sent,'acked':self.acked,'bytes':self.bytes,'started_ms':self.started_ms,'finished_ms':self.finished_ms}


def publish(replay_path, topic, partitions, journal, speed=0, rate=0, stop=None, progress=None, journal_every=10000):
    """Publish the replay input in seq order.

    speed>0 replays on a virtual clock (speed x availability time); rate>0 caps records/s; both 0 = as fast as
    possible (seeding a drain backlog). The Kafka CreateTime of each record is its producer timestamp.
    """
    progress = progress or Progress()
    producer = Producer({'bootstrap.servers':bootstrap(),'broker.address.family':'v4','enable.idempotence':True,
                         'acks':'all','compression.type':'lz4','linger.ms':20,'batch.size':1_000_000,
                         'queue.buffering.max.kbytes':262144,'queue.buffering.max.messages':1_000_000})
    con = connection(ordered=True)
    reader = con.execute(f"SELECT seq,available_us,kind||'|'||id k,to_json(s) v FROM read_parquet({sqlstr(replay_path)}) s").fetch_record_batch(50_000)
    counts = [0]*partitions
    errors = []
    def ack(err, msg):
        if err:
            errors.append(str(err))
        else:
            with progress.lock:
                progress.acked += 1
    clock_start = time.monotonic()
    with progress.lock:
        progress.started_ms = time.time_ns()//1_000_000
    first = None
    sent = 0
    nbytes = 0
    with Path(journal).open('w') as log:
        for batch in reader:
            seqs, avail, keys, values = (batch.column(i).to_pylist() for i in range(4))
            for seq, available_us, key, value in zip(seqs, avail, keys, values):
                if stop is not None and stop.is_set():
                    raise RuntimeError('Replay interrupted')
                if first is None:
                    first = available_us
                if speed or rate:
                    target = (available_us-first)/1e6/speed if speed else sent/rate
                    delay = target-(time.monotonic()-clock_start)
                    if delay > 0.002:
                        producer.poll(0)
                        time.sleep(min(delay, 0.05) if speed else delay)
                k = key.encode()
                p = partition_of(k, partitions)
                payload = value.encode()
                while True:
                    try:
                        producer.produce(topic, key=k, value=payload, partition=p, on_delivery=ack)
                        break
                    except BufferError:
                        producer.poll(0.05)
                counts[p] += 1
                sent += 1
                nbytes += len(payload)
                if sent % 1000 == 0:
                    producer.poll(0)
                    with progress.lock:
                        progress.sent = sent; progress.bytes = nbytes
                if seq % journal_every == 0:
                    log.write(json.dumps({'seq':seq,'partition':p,'offset':counts[p]-1,'producer_ms':time.time_ns()//1_000_000,
                                          'available_us':available_us})+'\n')
        remaining = producer.flush(300)
    con.close()
    with progress.lock:
        progress.sent = sent; progress.bytes = nbytes; progress.finished_ms = time.time_ns()//1_000_000
    if remaining or errors:
        raise RuntimeError(f'Producer delivery failure: pending={remaining} errors={errors[:3]}')
    snapshot = progress.snapshot()
    return {'counts':counts,'acknowledged':snapshot['acked'],'seconds':time.monotonic()-clock_start,
            'payload_bytes':snapshot['bytes'],'mean_message_bytes':snapshot['bytes']/max(1,sent),
            'offered_records_per_s':sent/max(1e-9,time.monotonic()-clock_start),'speed':speed,'rate':rate}


def seed_source(replay_path, slice_info, partitions, directory):
    """Shared, immutable drain backlog: published once per (input hash, partitions) and reused read-only."""
    topic = f"src_{slice_info['input_sha256'][:12]}_p{partitions}"
    counts = plan_counts(replay_path, partitions)
    Path(directory).mkdir(parents=True, exist_ok=True)
    record = Path(directory)/f'{topic}.json'
    existing = topic_partitions(topic, wait_s=0)   # absent is normal here: do not wait for it
    if existing is not None:
        if existing == partitions and end_offsets(topic, partitions) == counts and record.exists():
            return topic, counts, json.loads(record.read_text())
        delete_topics([topic])
        time.sleep(5)
    create_topics([topic], partitions)
    result = publish(replay_path, topic, partitions, Path(directory)/f'{topic}.journal.jsonl')
    if result['counts'] != counts:
        raise RuntimeError('Seeded offsets differ from the frozen plan')
    if end_offsets(topic, partitions) != counts:
        raise RuntimeError('Seed topic end offsets differ from the frozen plan')
    record.write_text(json.dumps({'topic':topic,'counts':counts,**{k:v for k,v in result.items() if k!='counts'}},indent=2))
    return topic, counts, json.loads(record.read_text())
