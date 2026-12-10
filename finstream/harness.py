"""Benchmark harness: isolated bounded/paced runs, exact offsets, independent oracle and preserved failures.

A suite YAML defines named input slices, a baseline run configuration and ordered phases of experiments. Each run
gets its own output topics, ClickHouse database, Iceberg namespace, Kafka consumer groups and evidence directory.
Drain runs read a shared immutable seed topic with frozen stop offsets; paced runs publish into a per-run topic
while the job runs. Nothing in the protocol assumes a particular dataset length.
"""
import copy
import csv
import datetime as dt
import fnmatch
import hashlib
import json
import os
from pathlib import Path
import random
import statistics
import threading
import time
import traceback
import uuid

import requests
import yaml

from . import cluster
from .monitor import FlinkSampler, fault_controller, offered_series, recovery_report, rest, throughput
from .oracle import digest, metric_windows_arg, oracle, verify, verify_digest
from .replay import (Progress, create_topics, delete_topics, make_slice, plan_counts, publish,
                     run_topics, seed_source, topic_partitions, end_offsets)
from .services import namespace, wait_health

SINK_MODES = {'full':['hot','cold'],'clickhouse':['hot'],'kafka':['kafka'],'blackhole':[]}
DEFAULT_WINDOWS = [15,60,1440]


def submit(input_topic, output, counts, cutoff, config, run_dir):
    jars = rest('/jars')['files']
    if jars:
        jar_id = jars[0]['id']
    else:
        # The job jar ships in the Flink image; upload it once through REST (no host Java needed).
        jar = Path(run_dir)/'finstream.jar'
        jar.write_bytes(cluster.jar_bytes())
        with jar.open('rb') as stream:
            upload = rest('/jars/upload','POST',timeout=300,files={'jarfile':('finstream.jar',stream,'application/java-archive')})
        jar_id = Path(upload['filename']).name
        jar.unlink()
    args = ['--broker',os.getenv('KAFKA_BOOTSTRAP_INTERNAL',os.getenv('KAFKA_BOOTSTRAP','kafka:9092')),'--input',input_topic,'--output',output,
            '--counts',','.join(map(str,counts)),'--cutoff',str(cutoff),'--parallelism',str(config.get('parallelism',1)),
            '--window',config.get('window','incremental'),'--windows',','.join(map(str,config.get('windows',DEFAULT_WINDOWS))),
            '--sink','blackhole' if config.get('sink')=='blackhole' else 'kafka',
            '--latency-every',str(int(config.get('latency_every',0))),
            '--checkpoint-ms',str(config.get('checkpoint_ms',30000)),'--checkpoint-timeout-ms',str(config.get('checkpoint_timeout_ms',600000)),
            '--history-start',str(config.get('history_start_us',0))]
    if metric_windows_arg(config.get('metric_windows')):
        args += ['--metric-windows',metric_windows_arg(config.get('metric_windows'))]
    model_path = Path('artifacts/research/models.json')
    protocol_path = Path('artifacts/research/protocol.json')
    if model_path.exists() and protocol_path.exists():
        protocol = json.loads(protocol_path.read_text())
        freeze = int(dt.datetime.fromisoformat(protocol['validation_end_exclusive']).replace(tzinfo=dt.timezone.utc).timestamp()*1e6)
        args += ['--model-json',model_path.read_text(),'--model-cutoff',str(freeze)]
    try:
        return rest('/jars/'+jar_id+'/run','POST',timeout=300,json={'entryClass':'io.finstream.Job','programArgsList':args,
                    'parallelism':config.get('parallelism',1)})['jobid']
    except requests.ReadTimeout:
        matches = [j for j in rest('/jobs/overview')['jobs'] if j.get('name')=='FinStream '+output]
        if matches:
            return matches[-1]['jid']
        raise


def accumulator_digest(job_id):
    groups = {}
    for acc in rest(f'/jobs/{job_id}/accumulators').get('user-task-accumulators',[]):
        parts = acc['name'].split('|')
        if len(parts) != 4 or parts[0] != 'digest':
            continue
        group = groups.setdefault(f'{parts[1]}|{parts[2]}',{'keys':0,'count':0,'sources':0,'open':0.,'close':0.,'volume':0.})
        group[parts[3]] = float(acc['value']) if parts[3] in ('open','close','volume') else int(float(acc['value']))
    return groups


def oracle_cache(suite_dir, slice_name, slice_path, slice_info, cfg):
    key = json.dumps({'slice':slice_info['input_sha256'],'cutoff':slice_info['cutoff_us'],'windows':cfg.get('windows',DEFAULT_WINDOWS),
                      'metric_windows':cfg.get('metric_windows') or {}},sort_keys=True)
    path = Path(suite_dir)/'oracle'/f"{slice_name}_{hashlib.sha256(key.encode()).hexdigest()[:10]}.parquet"
    path.parent.mkdir(exist_ok=True)
    if not path.exists():
        started = time.monotonic()
        counts = oracle(slice_path, str(path)+'.part', slice_info['cutoff_us'], cfg.get('windows',DEFAULT_WINDOWS),
                        metric_windows=cfg.get('metric_windows'))
        Path(str(path)+'.part').replace(path)
        path.with_suffix('.json').write_text(json.dumps({'records_by_kind':counts,'seconds':time.monotonic()-started,'key':json.loads(key)},indent=2))
    digest_path = path.with_suffix('.digest.json')
    if not digest_path.exists():
        digest_path.write_text(json.dumps(digest(path)))
    return path, json.loads(digest_path.read_text())


def run_one(cfg, slice_name, slice_path, slice_info, directory, suite_dir):
    directory = Path(directory)
    directory.mkdir(parents=True, exist_ok=False)
    run_id = directory.name
    output = 'fs_'+run_id+'_out'
    partitions = int(cfg.get('partitions',16))
    sink = cfg.get('sink','full')
    verify_mode = cfg.get('verify','full')
    paced = bool(cfg.get('speed') or cfg.get('rate'))
    fault = cfg.get('fault') if cfg.get('fault') not in (None,'','none') else None
    started = time.monotonic()
    status, errors, job_id = 'FAIL', [], None
    done, resource_done = threading.Event(), threading.Event()
    threads, sinks, producer_thread = [], None, None
    progress = Progress() if paced else None
    summary = {'run_id':run_id,'name':cfg['name'],'group':cfg['group'],'phase':cfg.get('phase'),'slice':slice_name,
               'sink':sink,'window':cfg.get('window','incremental'),'windows':','.join(map(str,cfg.get('windows',DEFAULT_WINDOWS))),
               'workers':cfg.get('workers'),'parallelism':cfg.get('parallelism',1),'protocol':'paced' if paced else 'drain',
               'speed':cfg.get('speed',0),'rate':cfg.get('rate',0),'fault':cfg.get('fault','none'),'verify':verify_mode}
    (directory/'manifest.json').write_text(json.dumps({'config':cfg,'slice_name':slice_name,'slice':slice_info,'run_id':run_id,
        'platform':cluster.name(),'namespace':cluster.NAMESPACE,'protocol':summary['protocol']},indent=2,default=str))
    try:
        from .resources import configure_workers, observe_resources
        resource_info = configure_workers(cfg)
        (directory/'resource_config.json').write_text(json.dumps(resource_info,indent=2))
        summary['oversubscribed'] = resource_info.get('oversubscribed',False)
        threading.Thread(target=observe_resources,args=(directory,resource_done),daemon=True).start()
        if int(cfg.get('parallelism',1)) > partitions:
            raise RuntimeError(f'INVALID: parallelism {cfg.get("parallelism")} > {partitions} input partitions')
        oracle_path, expected_digest = (oracle_cache(suite_dir, slice_name, slice_path, slice_info, cfg)
                                        if verify_mode != 'none' else (None, None))
        summary['oracle'] = str(oracle_path) if oracle_path else None
        if paced:
            input_topic = 'fs_'+run_id+'_in'
            create_topics([input_topic], partitions)
            counts = plan_counts(slice_path, partitions)
            seed = None
        else:
            input_topic, counts, seed = seed_source(slice_path, slice_info, partitions, Path(suite_dir)/'seeds')
        actual = topic_partitions(input_topic)
        if actual != partitions:
            raise RuntimeError(f'INVALID: input topic {input_topic} has {actual} partitions, expected {partitions}')
        create_topics(run_topics(output), partitions)
        (directory/'offsets.json').write_text(json.dumps({'input':input_topic,'start':[0]*partitions,'stop':counts,'output':output},indent=2))
        total = sum(counts)
        summary['input_rows'] = total
        modes = SINK_MODES[sink]
        if modes:
            sinks = SinkManager_for(run_id, directory, modes, cfg)
            sinks.start_all()
        cfg['history_start_us'] = slice_info['start_us']
        job_start_ms = time.time_ns()//1_000_000
        job_id = submit(input_topic, output, counts, slice_info['cutoff_us'], cfg, directory)
        (directory/'job.json').write_text(json.dumps({'job_id':job_id,'submitted_ms':job_start_ms}))
        if cfg.get('live_research') and sink in ('clickhouse','full'):
            from .research_sink import mirror_research
            t = threading.Thread(target=mirror_research,args=(output+'_research',run_id,done),daemon=True)
            t.start(); threads.append(t)
        producer_result = {}
        if paced:
            def produce():
                try:
                    producer_result.update(publish(slice_path, input_topic, partitions, directory/'journal.jsonl',
                                                   speed=cfg.get('speed',0), rate=cfg.get('rate',0), stop=done, progress=progress))
                except Exception as e:
                    errors.append('producer: '+str(e))
            producer_thread = threading.Thread(target=produce, daemon=True); producer_thread.start()
        sampler = FlinkSampler(job_id, output, progress, total, cfg.get('sample_interval_s',2.0),
                               sink_groups=[f'{output}_{m}' for m in modes])
        sampler_thread = threading.Thread(target=sampler.run,args=(done,directory/'metrics.jsonl'),daemon=True); sampler_thread.start()
        if fault:
            t = threading.Thread(target=fault_controller,args=(job_id,fault,directory,done,errors,sinks,
                                 cfg.get('fault_after_s',60),cfg.get('fault_timeout_s',1800),cfg.get('consumer_restart_s',10)),daemon=True)
            t.start(); threads.append(t)
        deadline = time.monotonic()+cfg.get('timeout_s',3600)
        finished_ms = None
        while time.monotonic() < deadline:
            job = rest('/jobs/'+job_id)
            state = job['state']
            if state == 'FINISHED':
                finished_ms = job.get('end-time') or time.time_ns()//1_000_000
                break
            if state in ('FAILED','CANCELED','SUSPENDED'):
                (directory/'exceptions.json').write_text(json.dumps(rest(f'/jobs/{job_id}/exceptions'),indent=2))
                raise RuntimeError('Flink job ended '+state)
            hard = [e for e in errors if 'INVALID' in e or 'producer' in e]
            if hard:
                raise RuntimeError('; '.join(hard))
            if sinks and sinks.errors():
                raise RuntimeError('; '.join(sinks.errors()))
            time.sleep(1)
        else:
            raise TimeoutError('Run exceeded timeout_s')
        (directory/'checkpoints.json').write_text(json.dumps(rest(f'/jobs/{job_id}/checkpoints'),indent=2))
        done.set()
        sampler_thread.join(30)
        for t in threads:
            t.join(60)
        if producer_thread:
            producer_thread.join(600)
            if producer_result.get('counts') != counts:
                raise RuntimeError('Producer offsets differ from frozen bounds')
            (directory/'producer.json').write_text(json.dumps(producer_result,indent=2))
        if errors:
            raise RuntimeError('; '.join(errors))
        from .research_sink import export_research
        export_research(output+'_research', directory, run_id, sink)
        if sinks:
            sinks.finish(cfg.get('settle_timeout_s',3600))
            if sinks.errors():
                raise RuntimeError('; '.join(sinks.errors()))
        verdicts = verify_run(cfg, run_id, job_id, directory, sink, verify_mode, oracle_path, expected_digest, slice_name, slice_path, slice_info, suite_dir)
        summary['verification'] = {k:v.get('status') for k,v in verdicts.items()}
        status = 'PASS' if all(v.get('status')=='PASS' for v in verdicts.values()) else 'FAIL'
        # Processing semantics evidence: physical vs logical output and sink redelivery.
        semantics = {'output_topic_messages':sum(end_offsets(output, partitions))}
        if 'hot' in modes:
            from .sinks import hot_semantics
            semantics.update(hot_semantics(run_id))
        logical = verdicts.get('hot',verdicts.get('kafka',{})).get('expected_rows')
        if logical is not None:
            semantics['logical_output_keys'] = logical
            semantics['duplicate_output_emissions'] = semantics['output_topic_messages']-logical
        (directory/'semantics.json').write_text(json.dumps(semantics,indent=2))
        summary['semantics'] = semantics
        # Throughput, Kafka lag and backpressure from the time series.
        samples = sampler.samples
        mean_bytes = (producer_result or seed or {}).get('mean_message_bytes')
        raw_per_record = slice_info.get('raw_bytes_estimate',0)/max(1,slice_info['input_rows'])
        tp = throughput(samples, total, job_start_ms, finished_ms, cfg.get('warmup_s',300), cfg.get('measure_s',900),
                        cfg.get('min_measure_s',60), mean_bytes, raw_per_record, offered_series(samples) if paced else None)
        if paced:
            tp['offered_records_per_s'] = producer_result.get('offered_records_per_s')
        (directory/'throughput.json').write_text(json.dumps(tp,indent=2))
        summary.update({'processing_s':tp['processing_s'],'bounded_records_per_s':tp['bounded_records_per_s'],
                        'steady_records_per_s':tp['steady_state'].get('records_per_s'),'steady_status':tp['steady_state']['status'],
                        'steady_raw_GBps':tp['steady_state'].get('raw_equivalent_GBps'),
                        'kafka_lag_p95':(tp.get('kafka_lag_records') or {}).get('p95'),
                        'kafka_lag_max':(tp.get('kafka_lag_records') or {}).get('max'),
                        'max_backpressure_ms_per_s':tp.get('max_operator_backpressure_ms_per_s'),
                        'offered_records_per_s':tp.get('offered_records_per_s')})
        from .latency import final_latency, source_latency
        if int(cfg.get('latency_every',0)) > 0:
            lat = source_latency(output+'_latency', directory, 'paced: producer runs during job' if paced else
                                 'drain: producer timestamp is seed time, value = backlog age, not processing latency')
            summary['source_latency_p50_ms'] = lat['overall']['source_to_processed_ms'].get('p50')
            summary['source_latency_p99_ms'] = lat['overall']['source_to_processed_ms'].get('p99')
        if 'hot' in modes:
            fl = final_latency(directory)
            summary['final_latency_groups'] = len(fl.get('groups',[]))
        if fault:
            timeline = json.loads((directory/'fault_timeline.json').read_text()) if (directory/'fault_timeline.json').exists() else []
            report = recovery_report(timeline, samples, cfg.get('rate'))
            report['logical_result_equals_oracle'] = status == 'PASS'
            report['semantics'] = semantics
            (directory/'fault_report.json').write_text(json.dumps(report,indent=2,default=str))
            summary.update({k:report.get(k) for k in ('detection_s','restore_s','catchup_s','total_recovery_s','reprocessed_source_records')})
            summary['fault_status'] = report.get('status')
        summary.update({'status':status,'total_s':time.monotonic()-started})
        (directory/'summary.json').write_text(json.dumps(summary,indent=2,default=str))
        return summary
    except Exception as e:
        summary.update({'status':'INVALID' if 'INVALID' in str(e) else 'FAIL','error':str(e) or type(e).__name__,'total_s':time.monotonic()-started})
        (directory/'failure.txt').write_text(traceback.format_exc())
        (directory/'summary.json').write_text(json.dumps(summary,indent=2,default=str))
        if job_id:
            try:
                rest('/jobs/'+job_id,'PATCH',params={'mode':'cancel'})
            except Exception:
                pass
        return summary
    finally:
        done.set(); resource_done.set()
        if sinks:
            sinks.stop()


def SinkManager_for(run_id, directory, modes, cfg):
    from .sinks import SinkManager
    return SinkManager(run_id, directory, modes, cfg.get('sink_settings'), cfg.get('timeout_s',3600)+cfg.get('settle_timeout_s',3600))


def verify_run(cfg, run_id, job_id, directory, sink, mode, oracle_path, expected_digest, slice_name, slice_path, slice_info, suite_dir):
    verdicts = {}
    if mode == 'none':
        return verdicts
    from .sinks import collector_export, export_cold, export_hot, hot_digest
    if sink == 'blackhole':
        verdicts['blackhole'] = verify_digest(expected_digest, accumulator_digest(job_id), directory, name='digest_verdict.json')
        return verdicts
    if sink in ('clickhouse','full'):
        if mode == 'full':
            export_hot(run_id, directory/'hot.parquet')
            verdicts['hot'] = verify(oracle_path, directory/'hot.parquet', directory)
        else:
            verdicts['hot'] = verify_digest(expected_digest, hot_digest(run_id), directory, name='digest_verdict.json')
    if sink == 'full' and mode == 'full':
        stats = export_cold(run_id, directory/'cold.parquet')
        (directory/'cold_verify').mkdir()
        verdicts['cold'] = verify(oracle_path, directory/'cold.parquet', directory/'cold_verify')
        verdicts['cold']['iceberg_rows'] = stats
    if sink == 'kafka':
        collector_export(directory, directory/'kafka.parquet')
        verdicts['kafka'] = (verify(oracle_path, directory/'kafka.parquet', directory) if mode=='full'
                             else verify_digest(expected_digest, digest(directory/'kafka.parquet'), directory, name='digest_verdict.json'))
    if mode == 'full' and sink in ('clickhouse','full'):
        from .burst import verify_emerging
        verdicts['emerging'] = verify_emerging(namespace(run_id), directory/'hot.parquet', directory,
                                               slice_info['start_us'], slice_info['cutoff_us'], cfg.get('windows',DEFAULT_WINDOWS))
    if mode == 'full' and cfg.get('verify_online',True):
        from .online_verify import verify_online
        verdicts['online'] = verify_online(cfg.get('data','data'), slice_path, directory, slice_info,
                                           cache=Path(suite_dir)/'online_oracle'/slice_info['input_sha256'][:12])
    return verdicts


# ------------------------------------------------------------------------------------------------- suite

def expand(config):
    """Ordered phases of concrete run configurations (baseline + overrides, repeats, seeded shuffle)."""
    baseline = config.get('baseline',{})
    rng = random.Random(config.get('seed',42))
    phases = []
    for phase in config.get('phases',[]):
        runs = []
        repeat = int(phase.get('repeat',config.get('repeat',1)))
        for experiment in phase.get('experiments',[]):
            for i in range(int(experiment.get('repeat',repeat))):
                cfg = {**copy.deepcopy(baseline),**copy.deepcopy(experiment)}
                cfg.pop('repeat',None)
                cfg['group'] = experiment['name']
                cfg['phase'] = phase['name']
                cfg['name'] = experiment['name'] if int(experiment.get('repeat',repeat)) == 1 else f"{experiment['name']}_r{i+1}"
                cfg['partitions'] = config.get('partitions',16)
                cfg['data'] = config.get('data','data')
                runs.append(cfg)
        if phase.get('shuffle',True):
            rng.shuffle(runs)
        phases.append({'name':phase['name'],'gate':phase.get('gate',False),'runs':runs})
    return phases


def resolve_rate(cfg, rows):
    """rate: {of: GROUP, fraction: F} -> F x median bounded throughput of that group's PASS runs."""
    rate = cfg.get('rate')
    if isinstance(rate, dict):
        values = [r['bounded_records_per_s'] for r in rows if r.get('group')==rate['of'] and r.get('status')=='PASS']
        if not values:
            raise RuntimeError(f"INVALID: reference group {rate['of']} has no PASS run for rate resolution")
        cfg['rate_reference'] = {'group':rate['of'],'fraction':rate['fraction'],'median_capacity':statistics.median(values)}
        cfg['rate'] = round(float(rate['fraction'])*statistics.median(values),3)
    return cfg


def prepare_slice(root, results, dataset, name, params):
    key = json.dumps({'dataset':dataset['manifest_sha256'],**(params or {})},sort_keys=True)
    directory = Path(results)/'slices'/(name+'_'+hashlib.sha256(key.encode()).hexdigest()[:12])
    path = directory/'input.parquet'
    if not path.exists():
        directory.mkdir(parents=True, exist_ok=True)
        info = make_slice(root, str(path)+'.part', **(params or {}))
        Path(str(path)+'.part').replace(path)
        Path(str(path)+'.part').with_suffix('.json').unlink(missing_ok=True)   # make_slice's own sidecar
        info['path'] = str(path)
        path.with_suffix('.json').write_text(json.dumps(info,indent=2))
    info = json.loads(path.with_suffix('.json').read_text())
    return path, info


def suite(config_path='configs/remote.yaml', resume=False, only=None):
    config = yaml.safe_load(Path(config_path).read_text())
    root = Path(config.get('data','data'))
    results = Path(config.get('results','results'))
    dataset = json.loads((root/'manifest.json').read_text())
    if config.get('replication'):
        os.environ['KAFKA_REPLICATION'] = str(config['replication'])
    code = hashlib.sha256()
    for source in sorted(Path('finstream').glob('*.py'))+sorted(Path('streaming').rglob('*.java'))+[Path('streaming/pom.xml')]:
        code.update(str(source).encode()); code.update(source.read_bytes())
    model_path = Path('artifacts/research/models.json')
    identity = {'dataset':dataset['manifest_sha256'],'code':code.hexdigest(),
                'model':hashlib.sha256(model_path.read_bytes()).hexdigest() if model_path.exists() else 'untrained','config':config}
    tag = hashlib.sha256(json.dumps(identity,sort_keys=True).encode()).hexdigest()[:12]
    directory = results/('suite_'+tag)
    directory.mkdir(parents=True, exist_ok=True)
    (directory/'identity.json').write_text(json.dumps({**identity,'platform':cluster.name(),'config_path':str(config_path)},indent=2))
    wait_health()
    slices = {}
    rows = []
    for row_path in sorted(directory.glob('*/summary.json')):
        rows.append(json.loads(row_path.read_text()))
    for phase in expand(config):
        for cfg in phase['runs']:
            if only and not fnmatch.fnmatch(cfg['name'], only):
                continue
            run_dir = directory/(cfg['name']+'_'+tag[:6])
            previous = [r for r in rows if r.get('name')==cfg['name']]
            if resume and any(r.get('status')=='PASS' for r in previous):
                continue
            if run_dir.exists():
                run_dir = directory/(cfg['name']+'_'+tag[:6]+'_a'+uuid.uuid4().hex[:4])
            slice_name = cfg.get('slice','full')
            if slice_name not in slices:
                slices[slice_name] = prepare_slice(root, results, dataset, slice_name, config.get('slices',{}).get(slice_name,{}))
            slice_path, slice_info = slices[slice_name]
            try:
                resolve_rate(cfg, rows)
            except RuntimeError as e:
                result = {'run_id':run_dir.name,'name':cfg['name'],'group':cfg['group'],'phase':phase['name'],'status':'INVALID','error':str(e)}
                rows.append(result); write_summary(directory, rows); continue
            print(f"RUN {phase['name']}/{cfg['name']} slice={slice_name} rows={slice_info['input_rows']}", flush=True)
            result = run_one(cfg, slice_name, slice_path, slice_info, run_dir, directory)
            rows.append(result)
            print(json.dumps({k:result.get(k) for k in ('run_id','status','bounded_records_per_s','steady_records_per_s','error')}), flush=True)
            if config.get('cleanup_after_pass',False) and result['status']=='PASS' and not cfg.get('keep',False):
                cleanup(result['run_id'])
            write_summary(directory, rows)
        if phase['gate'] and not all(r.get('status')=='PASS' for r in rows if r.get('phase')==phase['name']):
            raise RuntimeError(f"Gate phase {phase['name']} failed; see {directory}")
    report = aggregate(directory, rows, dataset)
    return report


def write_summary(directory, rows):
    flat = [{k:(json.dumps(v) if isinstance(v,(dict,list)) else v) for k,v in r.items()} for r in rows]
    fields = sorted({k for r in flat for k in r})
    with (Path(directory)/'summary.csv').open('w') as out:
        writer = csv.DictWriter(out, fieldnames=fields, extrasaction='ignore')
        writer.writeheader(); writer.writerows(flat)


def _stats(values):
    values = [v for v in values if v is not None]
    if not values:
        return {'median':None,'min':None,'max':None,'n':0}
    return {'median':statistics.median(values),'min':min(values),'max':max(values),'n':len(values)}


def aggregate(directory, rows, dataset):
    groups = {}
    for r in rows:
        groups.setdefault(r.get('group',r.get('name')),[]).append(r)
    aggregates = []
    for group, runs in groups.items():
        ok = [r for r in runs if r.get('status')=='PASS']
        aggregates.append({'group':group,'phase':runs[0].get('phase'),'workers':runs[0].get('workers'),'sink':runs[0].get('sink'),
            'window':runs[0].get('window'),'windows':runs[0].get('windows'),'protocol':runs[0].get('protocol'),'fault':runs[0].get('fault'),
            'runs':len(runs),'pass':len(ok),'failed_or_invalid':len(runs)-len(ok),
            'bounded_records_per_s':_stats([r.get('bounded_records_per_s') for r in ok]),
            'steady_records_per_s':_stats([r.get('steady_records_per_s') for r in ok]),
            'kafka_lag_p95':_stats([r.get('kafka_lag_p95') for r in ok]),
            'source_latency_p99_ms':_stats([r.get('source_latency_p99_ms') for r in ok]),
            'total_recovery_s':_stats([r.get('total_recovery_s') for r in runs if r.get('total_recovery_s') is not None])})
    # Scale-out: speedup and efficiency relative to the 1-worker group of the same phase/slice/sink.
    for a in aggregates:
        if a['workers'] and a['phase'] and a['bounded_records_per_s']['median']:
            ref = [b for b in aggregates if b['phase']==a['phase'] and b['workers']==1 and b['sink']==a['sink'] and b['bounded_records_per_s']['median']]
            if ref:
                metric = 'steady_records_per_s' if a['steady_records_per_s']['median'] and ref[0]['steady_records_per_s']['median'] else 'bounded_records_per_s'
                a['speedup'] = a[metric]['median']/ref[0][metric]['median']
                a['efficiency'] = a['speedup']/a['workers']
                a['speedup_basis'] = metric
    (Path(directory)/'aggregates.json').write_text(json.dumps(aggregates,indent=2))
    report = {'suite':str(directory),'dataset_hash':dataset['manifest_sha256'],'runs':rows,'aggregates':aggregates,'platform':cluster.name()}
    (Path(directory)/'report.json').write_text(json.dumps(report,indent=2,default=str))
    html = ('<meta charset="utf-8"><title>FinStream benchmark</title><h1>FinStream benchmark</h1><h2>Aggregates</h2><pre>'
            + json.dumps(aggregates,indent=2) + '</pre><h2>Runs</h2><pre>' + json.dumps(rows,indent=2,default=str) + '</pre>')
    (Path(directory)/'report.html').write_text(html)
    return report


def cleanup(run_id):
    """Per-run cleanup only: output topics, paced input topic, ClickHouse DB, Iceberg namespace, checkpoints."""
    import re
    from .services import catalog, ch, init_s3
    output = 'fs_'+run_id+'_out'
    delete_topics(run_topics(output)+['fs_'+run_id+'_in'])
    db = namespace(run_id)
    ch(f'DROP DATABASE IF EXISTS {db}')
    from pyiceberg.exceptions import NoSuchNamespaceError
    cat = catalog()
    try:
        for table in cat.list_tables(db):
            cat.purge_table(table)
        cat.drop_namespace(db)
    except NoSuchNamespaceError:
        pass
    from .gold import drop_gold
    drop_gold(run_id)
    for job_path in Path('results').glob(f'suite_*/{run_id}/job.json'):
        job_id = json.loads(job_path.read_text()).get('job_id','')
        if re.fullmatch('[0-9a-f]{32}', job_id):
            fs = init_s3()
            checkpoint_path = 'finstream/checkpoints/'+job_id
            if fs.get_file_info(checkpoint_path).type.name != 'NotFound':
                fs.delete_dir(checkpoint_path)
