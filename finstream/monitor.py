"""Time-series observation of a running Flink job and the derived throughput, lag and recovery measurements.

Positions come from the Kafka source reader's per-partition ``currentOffset`` metrics, which are restored from
checkpoints and therefore remain meaningful across a failover (task-level record counters restart from zero).
"""
import json
import os
from pathlib import Path
import re
import statistics
import threading
import time

import requests


def rest(path, method='GET', timeout=30, **kwargs):
    response = requests.request(method, os.getenv('FLINK_URL','http://localhost:8081')+path, timeout=timeout, **kwargs)
    response.raise_for_status()
    return response.json() if response.content else {}


OFFSET = re.compile(r'partition\.(\d+)\.currentOffset$')
LOAD_METRICS = ['busyTimeMsPerSecond','backPressuredTimeMsPerSecond','idleTimeMsPerSecond']


class FlinkSampler:
    def __init__(self, job_id, output, progress=None, total=None, interval_s=2.0, sink_groups=()):
        self.job_id, self.output, self.progress, self.total, self.interval_s = job_id, output, progress, total, interval_s
        self.sink_groups, self.sink_consumers = list(sink_groups), {}
        self.samples, self.source_vertex, self.offset_metrics, self.pending_metrics = [], None, [], []
        self.lock = threading.Lock()
        self.kafka_checked = 0

    def _discover(self):
        job = rest(f'/jobs/{self.job_id}')
        sources = [v for v in job.get('vertices',[]) if 'bounded-kafka' in v['name']]
        if sources:
            self.source_vertex = sources[0]['id']
            names = [m['id'] for m in rest(f'/jobs/{self.job_id}/vertices/{self.source_vertex}/subtasks/metrics')]
            self.offset_metrics = [n for n in names if OFFSET.search(n)]
            self.pending_metrics = [n for n in names if n.endswith('pendingRecords')]

    def _aggregate(self, vertex, names, agg='sum'):
        if not names:
            return {}
        values = {}
        for start in range(0, len(names), 20):
            chunk = names[start:start+20]
            for row in rest(f'/jobs/{self.job_id}/vertices/{vertex}/subtasks/metrics',params={'get':','.join(chunk),'agg':agg}):
                values[row['id']] = row
        return values

    def _kafka_committed(self):
        """Offsets committed by Flink on checkpoint completion (Kafka-side, checkpoint-granular lag)."""
        from confluent_kafka.admin import AdminClient
        from confluent_kafka import ConsumerGroupTopicPartitions
        admin = AdminClient({'bootstrap.servers':os.getenv('KAFKA_BOOTSTRAP','127.0.0.1:19092'),'broker.address.family':'v4'})
        result = admin.list_consumer_group_offsets([ConsumerGroupTopicPartitions('flink_'+self.output)])
        group = list(result.values())[0].result(20)
        return sum(max(0,tp.offset) for tp in group.topic_partitions)

    def _sink_lag(self):
        """Committed offsets and lag of each external sink consumer group on the output topic."""
        from confluent_kafka import Consumer, TopicPartition
        result = {}
        for group in self.sink_groups:
            consumer = self.sink_consumers.get(group)
            if consumer is None:
                # Same group id, never subscribes: reads committed offsets without joining the group.
                consumer = Consumer({'bootstrap.servers':os.getenv('KAFKA_BOOTSTRAP','127.0.0.1:19092'),'group.id':group,
                                     'enable.auto.commit':False,'broker.address.family':'v4'})
                self.sink_consumers[group] = consumer
            meta = consumer.list_topics(self.output, timeout=10).topics.get(self.output)
            parts = [TopicPartition(self.output, p) for p in (meta.partitions if meta else [])]
            committed = consumer.committed(parts, timeout=10) if parts else []
            ends = [consumer.get_watermark_offsets(tp, timeout=10, cached=False)[1] for tp in parts]
            done = sum(max(0, tp.offset) for tp in committed)
            result[group] = {'committed':done,'end':sum(ends),'lag':sum(ends)-done}
        return result

    def sample(self):
        row = {'wall_ms':time.time_ns()//1_000_000}
        try:
            job = rest(f'/jobs/{self.job_id}')
            row['state'] = job['state']
            row['vertices'] = [{'id':v['id'],'name':v['name'],'status':v['status'],'parallelism':v.get('parallelism'),
                                'write_records':v.get('metrics',{}).get('write-records'),'read_records':v.get('metrics',{}).get('read-records')}
                               for v in job.get('vertices',[])]
            if job['state'] == 'RUNNING':
                if not self.offset_metrics or not self.pending_metrics:
                    self._discover()
                if self.source_vertex:
                    offsets = self._aggregate(self.source_vertex, self.offset_metrics, 'max')
                    if offsets:
                        row['position'] = sum(max(0,float(v.get('max',0))) for v in offsets.values())
                        row['position_partitions'] = len(offsets)
                    pending = self._aggregate(self.source_vertex, self.pending_metrics, 'sum')
                    if pending:
                        row['pending_records'] = sum(float(v.get('sum',0)) for v in pending.values())
                    source = [v for v in row['vertices'] if v['id']==self.source_vertex]
                    if source:
                        row['source_write_records'] = source[0]['write_records']
                loads = []
                for v in job.get('vertices',[]):
                    if v['status'] != 'RUNNING':
                        continue
                    stats = self._aggregate(v['id'], LOAD_METRICS, 'max,avg')
                    loads.append({'name':v['name'],**{f"{k}_{a}":stats.get(k,{}).get(a) for k in LOAD_METRICS for a in ('max','avg')}})
                row['load'] = loads
            if time.monotonic()-self.kafka_checked > 10:
                self.kafka_checked = time.monotonic()
                try:
                    row['kafka_committed'] = self._kafka_committed()
                except Exception as e:
                    row['kafka_error'] = str(e)[:200]
        except Exception as e:
            row['error'] = str(e)[:300]
        if self.sink_groups:
            try:
                sinks = self._sink_lag()
                row['sinks'] = sinks
                row['sink_lag'] = sum(v['lag'] for v in sinks.values())
                row['sink_committed'] = sum(v['committed'] for v in sinks.values())
            except Exception as e:
                row['sink_error'] = str(e)[:200]
        if self.progress is not None:
            row['producer'] = self.progress.snapshot()
        with self.lock:
            self.samples.append(row)
        return row

    def run(self, done:threading.Event, path):
        with Path(path).open('w') as out:
            while not done.is_set():
                out.write(json.dumps(self.sample())+'\n'); out.flush()
                done.wait(self.interval_s)
            out.write(json.dumps(self.sample())+'\n')
        for consumer in self.sink_consumers.values():
            consumer.close()


def _value_at(series, t):
    """Linear interpolation of a monotone (t, value) series."""
    before = [p for p in series if p[0] <= t]
    after = [p for p in series if p[0] >= t]
    if not before or not after:
        return None
    (t0,v0),(t1,v1) = before[-1], after[0]
    return v0 if t1 == t0 else v0+(v1-v0)*(t-t0)/(t1-t0)


def throughput(samples, total, started_ms, finished_ms, warmup_s=300, measure_s=900, min_measure_s=60,
               mean_message_bytes=None, raw_bytes_per_record=None, offered=None):
    """Bounded and steady-state processing rates, Kafka lag and per-operator load during the measurement window."""
    series = [(s['wall_ms'],s['position']) for s in samples if s.get('position') is not None]
    basis = 'kafka currentOffset'
    if len(series) < 2:
        series = [(s['wall_ms'],s['source_write_records']) for s in samples if s.get('source_write_records') is not None]
        basis = 'source vertex write-records'
    duration = max(1e-9,(finished_ms-started_ms)/1000)
    result = {'records':total,'processing_s':duration,'bounded_records_per_s':total/duration,'position_basis':basis}
    complete = next((t for t,v in series if v >= total), finished_ms)
    t1 = started_ms+warmup_s*1000
    t2 = min(t1+measure_s*1000, complete-10_000)
    if series and t2-t1 >= min_measure_s*1000:
        p1, p2 = _value_at(series,t1), _value_at(series,t2)
        if p1 is not None and p2 is not None:
            q = (p2-p1)/((t2-t1)/1000)
            window = [(t,v) for t,v in series if t1 <= t <= t2]
            rates = [(b[1]-a[1])/max(1e-9,(b[0]-a[0])/1000) for a,b in zip(window,window[1:])]
            result['steady_state'] = {'status':'MEASURED','warmup_s':warmup_s,'measure_s':(t2-t1)/1000,'records_per_s':q,
                                      'interval_rate_p10':_quantile(rates,.1),'interval_rate_p50':_quantile(rates,.5),'interval_rate_p90':_quantile(rates,.9)}
            if mean_message_bytes:
                result['steady_state']['kafka_payload_GBps'] = q*mean_message_bytes/1e9
            if raw_bytes_per_record:
                result['steady_state']['raw_equivalent_GBps'] = q*raw_bytes_per_record/1e9
    if 'steady_state' not in result:
        result['steady_state'] = {'status':'TOO_SHORT','warmup_s':warmup_s,'required_measure_s':min_measure_s,
                                  'available_s':max(0,(complete-10_000-t1)/1000)}
    if mean_message_bytes:
        result['bounded_kafka_payload_GBps'] = result['bounded_records_per_s']*mean_message_bytes/1e9
    if raw_bytes_per_record:
        result['bounded_raw_equivalent_GBps'] = result['bounded_records_per_s']*raw_bytes_per_record/1e9
    lo, hi = (t1, t2) if result['steady_state']['status']=='MEASURED' else (started_ms, finished_ms)
    pending = [s['pending_records'] for s in samples if s.get('pending_records') is not None and lo <= s['wall_ms'] <= hi]
    if pending:
        result['kafka_lag_records'] = {'p50':_quantile(pending,.5),'p95':_quantile(pending,.95),'max':max(pending),'n':len(pending),
                                       'source':'Flink KafkaSource pendingRecords (log end - current offset)'}
    committed = [(s['wall_ms'],s['kafka_committed']) for s in samples if s.get('kafka_committed') is not None]
    if committed and offered is not None:
        lags = [max(0,_value_at(offered,t) or 0)-c for t,c in committed if lo <= t <= hi and _value_at(offered,t) is not None]
        if lags:
            result['kafka_committed_lag_records'] = {'p50':_quantile(lags,.5),'max':max(lags),'n':len(lags),
                                                     'source':'producer acknowledged - group offsets committed on checkpoint'}
    operators = {}
    for s in samples:
        if lo <= s['wall_ms'] <= hi:
            for load in s.get('load',[]):
                operators.setdefault(load['name'],[]).append(load)
    result['operators'] = {name:{k:_mean([r.get(k) for r in rows]) for k in ('busyTimeMsPerSecond_max','busyTimeMsPerSecond_avg',
                                 'backPressuredTimeMsPerSecond_max','backPressuredTimeMsPerSecond_avg','idleTimeMsPerSecond_avg')}
                           for name,rows in operators.items()}
    bp = [v['backPressuredTimeMsPerSecond_max'] for v in result['operators'].values() if v['backPressuredTimeMsPerSecond_max'] is not None]
    result['max_operator_backpressure_ms_per_s'] = max(bp) if bp else None
    return result


def _quantile(values, q):
    values = sorted(v for v in values if v is not None)
    if not values:
        return None
    k = (len(values)-1)*q
    f = int(k)
    return values[f] if f+1 >= len(values) else values[f]+(values[f+1]-values[f])*(k-f)


def _mean(values):
    values = [float(v) for v in values if v is not None]
    return statistics.fmean(values) if values else None


def offered_series(samples):
    return [(s['wall_ms'],s['producer']['acked']) for s in samples if s.get('producer')]


# ---------------------------------------------------------------------------------------------------- faults

FAULT_ALIASES = {'in_progress':'tm_in_progress','completed':'tm_completed','sink':'clickhouse'}


def fault_controller(job_id, fault, directory, done, errors, sinks=None, after_s=60, timeout_s=1800, restart_delay_s=10):
    """Trigger one deterministic fault and record kill, detection and restore timestamps.

    tm_in_progress / tm_completed: kill a TaskManager while checkpoint N is IN_PROGRESS / right after N COMPLETED.
    consumer: SIGKILL the hot sink consumer process and start a replacement (resumes from committed offsets).
    clickhouse / kafka: force-delete the serving database pod / one Kafka broker pod.
    """
    from . import cluster
    fault = FAULT_ALIASES.get(fault, fault)
    directory = Path(directory)
    timeline = []
    def event(name, **values):
        timeline.append({'event':name,'wall_ms':time.time_ns()//1_000_000,**values})
        (directory/'fault_timeline.json').write_text(json.dumps(timeline,indent=2))
    try:
        deadline = time.monotonic()+timeout_s
        running_since = None
        while time.monotonic() < deadline and not done.is_set():
            if rest(f'/jobs/{job_id}')['state'] == 'RUNNING':
                running_since = running_since or time.monotonic()
                if time.monotonic()-running_since >= after_s:
                    break
            time.sleep(.5)
        else:
            errors.append('Fault INVALID: job finished/timed out before the fault warm-up elapsed'); event('trigger_not_reached'); return
        event('armed', fault=fault, after_s=after_s)
        evidence = None
        if fault in ('tm_in_progress','tm_completed'):
            seen = {c['id'] for c in rest(f'/jobs/{job_id}/checkpoints').get('history',[]) if c.get('status')=='COMPLETED'}
            while time.monotonic() < deadline and not done.is_set():
                history = rest(f'/jobs/{job_id}/checkpoints',timeout=10).get('history',[])
                if fault == 'tm_in_progress':
                    chosen = [c for c in history if c.get('status')=='IN_PROGRESS']
                else:
                    chosen = [c for c in history if c.get('status')=='COMPLETED' and c['id'] not in seen]
                if chosen:
                    trigger = max(chosen, key=lambda c:c['id'])
                    event('trigger', checkpoint_id=trigger['id'], checkpoint_status=trigger['status'])
                    evidence = cluster.kill('taskmanager')
                    event('kill', **evidence)
                    break
                time.sleep(.05)
            else:
                errors.append('Fault INVALID: requested checkpoint trigger was not reached'); event('trigger_not_reached'); return
            threading.Thread(target=cluster.restart_after_kill,args=(evidence,),daemon=True).start()
            _await_recovery(job_id, evidence['kill_ms'], event, errors, deadline)
        elif fault == 'consumer':
            evidence = sinks.kill('hot')
            event('kill', target='hot-sink-consumer', **evidence)
            time.sleep(restart_delay_s)
            sinks.start('hot')
            event('restart', target='hot-sink-consumer', attempt=sinks.attempts['hot'])
        elif fault in ('clickhouse','kafka'):
            evidence = cluster.kill(fault)
            event('kill', **evidence)
            cluster.restart_after_kill(evidence)
            if fault == 'kafka':
                _await_recovery(job_id, evidence['kill_ms'], event, errors, deadline, require_failover=False)
        else:
            raise ValueError('Unknown fault '+fault)
    except Exception as e:
        errors.append('Fault controller: '+str(e)); event('controller_error', error=str(e))


def _await_recovery(job_id, kill_ms, event, errors, deadline, require_failover=True):
    detected = False
    while time.monotonic() < deadline:
        job = rest(f'/jobs/{job_id}',timeout=10)
        state = job['state']
        if not detected and state != 'RUNNING':
            detected = True
            event('detected_by_poll', state=state)
        if state in ('FAILED','CANCELED','FINISHED'):
            event('terminal', state=state)
            if state != 'FINISHED':
                errors.append(f'Job {state} after fault')
            break
        if (detected or not require_failover) and state == 'RUNNING':
            tasks = [v['status'] for v in job.get('vertices',[])]
            if all(s in ('RUNNING','FINISHED') for s in tasks):
                checkpoints = rest(f'/jobs/{job_id}/checkpoints',timeout=10)
                restored = (checkpoints.get('latest') or {}).get('restored')
                if not require_failover or (restored and restored.get('restore_timestamp',0) >= kill_ms):
                    event('running_restored', restored=restored)
                    break
        time.sleep(.1)
    else:
        errors.append('FAIL: job did not recover before timeout')
    try:
        history = rest(f'/jobs/{job_id}/exceptions?maxExceptions=20').get('exceptionHistory',{}).get('entries',[])
        failures = sorted(e['timestamp'] for e in history if e.get('timestamp',0) >= kill_ms)
        if failures:
            event('jobmanager_failure_timestamp', failure_ms=failures[0], exception=next(e.get('exceptionName') for e in history if e['timestamp']==failures[0]))
    except Exception as e:
        event('exception_history_error', error=str(e))


SINK_FAULTS = ('hot-sink-consumer','clickhouse')


def recovery_report(timeline, samples, rate=None, stable_s=30):
    """Detection, restore and catch-up durations around one injected fault.

    Flink-side faults (TaskManager, Kafka broker): restore = job RUNNING again from a checkpoint restored after the
    kill; lag = Flink source pendingRecords; reprocessed = source position rewind. Sink-side faults (sink consumer,
    ClickHouse): restore = first sample after the kill where the sink group's committed offset advances; lag = sink
    consumer-group lag on the output topic; reprocessed = offsets written again (sink redelivery, see semantics).
    """
    def first(name):
        return next((e for e in timeline if e['event']==name), None)
    kill, restored = first('kill'), first('running_restored')
    if not kill:
        return {'status':'NO_FAULT'}
    kill_ms = kill.get('kill_ms', kill['wall_ms'])
    sink_side = kill.get('target') in SINK_FAULTS
    lag_field = 'sink_lag' if sink_side else 'pending_records'
    report = {'fault':kill.get('target'),'victim':kill.get('victim') or kill.get('pid'),'kill_ms':kill_ms,
              'trigger':first('trigger'),'restart':first('restart'),'lag_metric':lag_field}
    before = [s for s in samples if s['wall_ms'] < kill_ms]
    if sink_side:
        at_kill = max((s['sink_committed'] for s in before if s.get('sink_committed') is not None), default=None)
        moved = next((s for s in samples if s['wall_ms'] >= kill_ms and s.get('sink_committed') is not None
                      and at_kill is not None and s['sink_committed'] > at_kill), None)
        restart = first('restart')
        detect_ms = restart['wall_ms'] if restart else None
        if detect_ms:
            report['detection_s'] = (detect_ms-kill_ms)/1000
            report['detection_basis'] = 'replacement consumer started by the controller'
        if moved:
            restored = {'wall_ms':moved['wall_ms'],'restored':'sink committed offset advanced'}
            report['restore_s'] = (moved['wall_ms']-(detect_ms or kill_ms))/1000
    else:
        jm = first('jobmanager_failure_timestamp'); polled = first('detected_by_poll')
        detect_ms = jm['failure_ms'] if jm else polled['wall_ms'] if polled else None
        if detect_ms:
            report['detection_s'] = (detect_ms-kill_ms)/1000
            report['detection_basis'] = 'JobManager exception history timestamp' if jm else 'REST poll (100 ms)'
        if restored:
            report['restored_checkpoint'] = restored.get('restored')
            report['restore_s'] = (restored['wall_ms']-(detect_ms or kill_ms))/1000
    after = [s for s in samples if restored and s['wall_ms'] >= restored['wall_ms']]
    if not sink_side:
        pos_before = max((s['position'] for s in before if s.get('position') is not None), default=None)
        pos_after = next((s['position'] for s in after if s.get('position') is not None), None)
        if pos_before is not None and pos_after is not None:
            report['source_position_before_kill'] = pos_before
            report['source_position_after_restore'] = pos_after
            report['reprocessed_source_records'] = max(0, pos_before-pos_after)
    baseline = [s[lag_field] for s in before if s.get(lag_field) is not None and s['wall_ms'] >= kill_ms-60_000]
    base = statistics.median(baseline) if baseline else 0
    # Back to normal = within the pre-fault envelope. Sink lag is a sawtooth (batched inserts and commits), so its
    # pre-fault peak, not only 1.5 x median, bounds what "normal" looks like.
    threshold = max(base*1.5, max(baseline, default=0), base+max(1000,(rate or 0)*2))
    report['lag_baseline_records'] = base; report['catchup_threshold_records'] = threshold
    if restored:
        window = [s for s in after if s.get(lag_field) is not None]
        catchup = None
        for i, s in enumerate(window):
            if s[lag_field] <= threshold:
                horizon = s['wall_ms']+stable_s*1000
                stable = [x for x in window[i:] if x['wall_ms'] <= horizon]
                # Stable = every sample in [s, s+stable_s] is under the threshold and the series actually reaches the
                # horizon (or the run ends inside it). Samples are ~2 s apart, so the last one inside the interval is
                # almost never exactly stable_s after s: testing that gap instead pushed catch-up to the end of the run.
                observed = window[-1]['wall_ms'] >= horizon or stable[-1] is window[-1]
                if observed and all(x[lag_field] <= threshold for x in stable):
                    catchup = s['wall_ms']; break
        if catchup:
            report['catchup_s'] = (catchup-restored['wall_ms'])/1000
            report['total_recovery_s'] = (catchup-kill_ms)/1000
        report['peak_lag_records'] = max((s[lag_field] for s in window+[x for x in samples if kill_ms <= x['wall_ms'] and x.get(lag_field) is not None]), default=None)
    report['status'] = 'MEASURED' if 'total_recovery_s' in report else 'INCOMPLETE'
    return report
