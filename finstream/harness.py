"""Isolated bounded/paced replay with exact offsets, SQL oracle and preserved failures."""
import concurrent.futures as cf
import csv
import datetime as dt
import hashlib
import itertools
import json
import os
from pathlib import Path
import random
import shutil
import subprocess
import threading
import time
import traceback
import uuid

import numpy as np
import requests
import yaml

from .oracle import oracle,verify
from .prepare import connection,sqlstr
from .replay import make_slice,create_topics,plan_counts,publish
from .services import wait_health,namespace,ch
from .sinks import sink_worker,export_hot,export_cold


def rest(path,method='GET',**kwargs):
    response=requests.request(method,os.getenv('FLINK_URL','http://localhost:8081')+path,timeout=kwargs.pop('timeout',30),**kwargs)
    response.raise_for_status()
    return response.json()


def submit(topic,counts,cutoff,config,run_dir):
    jars=rest('/jars')['files']
    if jars:
        jar_id=jars[0]['id']
    else:
        # Flink REST uploads keep the submitted artifact in the cluster; no host Java required.
        result=subprocess.run(['docker','compose','exec','-T','jobmanager','cat','/opt/flink/usrlib/finstream.jar'],check=True,capture_output=True)
        jar=run_dir/'finstream.jar'
        jar.write_bytes(result.stdout)
        with jar.open('rb') as stream:
            upload=rest('/jars/upload','POST',files={'jarfile':('finstream.jar',stream,'application/java-archive')})
        jar_id=Path(upload['filename']).name
        jar.unlink()
    args=['--broker','kafka:9092','--input',topic,'--output',topic+'_out','--counts',','.join(map(str,counts)),
          '--cutoff',str(cutoff),'--parallelism',str(config.get('parallelism',1)),
          '--window',config.get('window','naive'),'--windows',','.join(map(str,config.get('windows',[15,60,1440]))),
          '--checkpoint-ms',str(config.get('checkpoint_ms',30000)),'--history-start',str(config.get('history_start_us',0))]
    model_path=Path('artifacts/research/models.json')
    protocol_path=Path('artifacts/research/protocol.json')
    if model_path.exists() and protocol_path.exists():
        protocol=json.loads(protocol_path.read_text())
        freeze=int(dt.datetime.fromisoformat(protocol['validation_end_exclusive']).replace(tzinfo=dt.timezone.utc).timestamp()*1e6)
        args+=['--model-json',model_path.read_text(),'--model-cutoff',str(freeze)]
    try:
        return rest('/jars/'+jar_id+'/run','POST',timeout=300,json={'entryClass':'io.finstream.Job','programArgsList':args,
                    'parallelism':config.get('parallelism',1)})['jobid']
    except requests.ReadTimeout:
        matches=[j for j in rest('/jobs/overview')['jobs'] if j.get('name')=='FinStream '+topic]
        if matches:
            return matches[-1]['jid']
        raise


def kill_trigger(job_id,kind,directory,done,errors,timeout=600):
    timeline=[]
    def event(name,**values):
        timeline.append({'event':name,'wall_ms':time.time_ns()//1000000,**values})
        (directory/'fault_timeline.json').write_text(json.dumps(timeline,indent=2))
    try:
        deadline=time.monotonic()+timeout
        while time.monotonic()<deadline and not done.is_set():
            checkpoints=rest(f'/jobs/{job_id}/checkpoints')
            history=checkpoints.get('history',[])
            eligible=[c for c in history if c.get('status')==('IN_PROGRESS' if kind=='in_progress' else 'COMPLETED')]
            if eligible:
                trigger=eligible[0]
                event('trigger',checkpoint_id=trigger['id'],checkpoint_status=trigger['status'])
                target='clickhouse' if kind=='sink' else 'taskmanager'
                ids=subprocess.check_output(['docker','compose','ps','-q',target],text=True).split()
                if not ids:
                    raise RuntimeError('Fault target is not running: '+target)
                victim=sorted(ids)[0]
                subprocess.run(['docker','kill','-s','SIGKILL',victim],check=True,capture_output=True)
                event('kill',service=target,container_id=victim)
                # A sink outage and a worker loss are measured as separate protocols.
                time.sleep(5)
                subprocess.run(['docker','start',victim],check=True,capture_output=True)
                event('restart_requested',service=target)
                return
            time.sleep(.1)
        errors.append('Fault INVALID: requested checkpoint trigger was not reached before job ended/timeout')
        event('trigger_not_reached')
    except Exception as e:
        errors.append('Fault controller: '+str(e))
        event('controller_error',error=str(e))


def run_one(config,replay_path,slice_info,directory):
    directory=Path(directory)
    directory.mkdir(parents=True,exist_ok=False)
    run_id=directory.name
    topic='fs_'+run_id
    partitions=int(config.get('partitions',8))
    counts=plan_counts(replay_path,partitions)
    snapshot={'config':config,'slice':slice_info,'offsets':counts,'run_id':run_id,'protocol':'bounded' if not config.get('speed',0) else 'paced-bounded',
              'host':{'cpu_count':os.cpu_count(),'affinity':sorted(os.sched_getaffinity(0)),'platform':os.uname().release}}
    (directory/'manifest.json').write_text(json.dumps(snapshot,indent=2))
    (directory/'offsets.json').write_text(json.dumps({'topic':topic,'start':[0]*partitions,'stop':counts},indent=2))
    completed=threading.Event()
    errors=[]
    pool=cf.ThreadPoolExecutor(max_workers=5)
    threads=[]
    job_id=None
    started=time.monotonic()
    status='FAIL'
    resource_done=threading.Event()
    resource_thread=None
    try:
        from .resources import configure_workers,observe_resources
        resource_info=configure_workers(config)
        (directory/'resource_config.json').write_text(json.dumps(resource_info,indent=2))
        resource_thread=threading.Thread(target=observe_resources,args=(directory,resource_done),daemon=True)
        resource_thread.start()
        cache=directory.parent/('oracle_'+ '_'.join(map(str,config.get('windows',[15,60,1440])))+'.parquet')
        if not cache.exists():
            oracle(replay_path,str(cache)+'.part',slice_info['cutoff_us'],config.get('windows',[15,60,1440]))
            Path(str(cache)+'.part').replace(cache)
        try:
            os.link(cache,directory/'oracle.parquet')
        except OSError:
            shutil.copyfile(cache,directory/'oracle.parquet')
        create_topics(topic,partitions)
        sink=config.get('sink','full')
        if sink in ('clickhouse','full'):
            threads.append(pool.submit(sink_worker,run_id,'hot',directory,completed,errors,config.get('timeout_s',900)+300))
        if sink=='full':
            threads.append(pool.submit(sink_worker,run_id,'cold',directory,completed,errors,config.get('timeout_s',900)+300))
        # Blackhole still collects Kafka output for independent correctness; it measures no hot/cold sinks.
        if sink=='blackhole':
            threads.append(pool.submit(sink_worker,run_id,'blackhole',directory,completed,errors,config.get('timeout_s',900)+300))
        speed=config.get('speed',0)
        if not speed:
            replay_result=publish(replay_path,topic,partitions,directory/'journal.jsonl')
        config['history_start_us']=slice_info['start_us']
        job_start_monotonic=time.monotonic()
        job_id=submit(topic,counts,slice_info['cutoff_us'],config,directory)
        (directory/'job.json').write_text(json.dumps({'job_id':job_id}))
        if speed:
            producer=pool.submit(publish,replay_path,topic,partitions,directory/'journal.jsonl',speed)
        if config.get('fault'):
            threads.append(pool.submit(kill_trigger,job_id,config['fault'],directory,completed,errors,config.get('timeout_s',900)))
        measure_start=time.monotonic()
        metrics=[]
        previous_state=None
        deadline=measure_start+config.get('timeout_s',900)
        while time.monotonic()<deadline:
            job=rest('/jobs/'+job_id)
            state=job['state']
            checkpoint=rest(f'/jobs/{job_id}/checkpoints')
            (directory/'checkpoints.json').write_text(json.dumps(checkpoint,indent=2))
            counters=[]
            for vertex in job.get('vertices',[]):
                counters.append({'id':vertex['id'],'name':vertex['name'],'metrics':vertex.get('metrics',{}),'status':vertex['status']})
            metrics.append({'wall_ms':time.time_ns()//1000000,'state':state,'vertices':counters,
                            'state_transition':state!=previous_state})
            previous_state=state
            if state=='FINISHED':
                break
            if state in ('FAILED','CANCELED','SUSPENDED'):
                (directory/'exceptions.json').write_text(json.dumps(rest(f'/jobs/{job_id}/exceptions'),indent=2))
                raise RuntimeError('Flink job ended '+state)
            if errors:
                raise RuntimeError('; '.join(errors))
            time.sleep(.5)
        else:
            raise TimeoutError('Bounded replay timed out')
        processing_s=time.monotonic()-job_start_monotonic
        if speed:
            replay_result=producer.result(180)
        if replay_result['counts']!=counts:
            raise RuntimeError('Producer offsets differ from frozen bounds')
        (directory/'producer.json').write_text(json.dumps(replay_result,indent=2))
        (directory/'metrics.json').write_text(json.dumps(metrics))
        from .research_sink import export_research
        export_research(topic+'_out_research',directory,run_id,config.get('sink','full'))
        completed.set()
        for thread in threads:
            thread.result(config.get('settle_timeout_s',config.get('timeout_s',900)))
        if errors:
            raise RuntimeError('; '.join(errors))
        if sink in ('clickhouse','full'):
            export_hot(run_id,directory/'hot.parquet')
            verdict=verify(directory/'oracle.parquet',directory/'hot.parquet',directory)
        else:
            # Deduplicate acknowledged output audit to a logical view for diagnostic runs.
            con=connection()
            con.execute(f'''COPY (SELECT * EXCLUDE(rn) FROM (SELECT *,row_number() OVER(
              PARTITION BY metric,dimension,window_minutes,window_end ORDER BY version DESC,emit_ms DESC) rn
              FROM read_parquet({sqlstr(directory/'blackhole_physical.parquet')})) WHERE rn=1)
              TO {sqlstr(directory/'hot.parquet')} (FORMAT PARQUET)''')
            con.close()
            verdict=verify(directory/'oracle.parquet',directory/'hot.parquet',directory)
        if sink=='full':
            export_cold(run_id,directory/'cold.parquet')
            cold_dir=directory/'cold_verify'
            cold_dir.mkdir()
            cold_verdict=verify(directory/'oracle.parquet',directory/'cold.parquet',cold_dir)
            if cold_verdict['status']!='PASS':
                verdict['status']='FAIL'
        from .online_verify import verify_online
        online_verdict=verify_online(config.get('data','data'),replay_path,directory,slice_info)
        if online_verdict['status']!='PASS':
            verdict['status']='FAIL'
        status=verdict['status']
        latency_summary={}
        if (directory/'latency.csv').exists():
            con=connection()
            latency_summary=con.execute(f'''SELECT metric,window_minutes,count(*) n,
              quantile_cont(visible_latency_ms,.5) p50,quantile_cont(visible_latency_ms,.95) p95,
              quantile_cont(visible_latency_ms,.99) p99,quantile_cont(visible_latency_ms,.999) p999
              FROM read_csv_auto({sqlstr(directory/'latency.csv')}) GROUP BY ALL''').fetchall()
            con.close()
        summary={'run_id':run_id,'status':status,'input_rows':sum(counts),'processing_s':processing_s,
                 'bounded_records_per_s':sum(counts)/processing_s,'total_s':time.monotonic()-started,
                 'sink':sink,'window':config.get('window','naive'),'parallelism':config.get('parallelism',1),
                 'speed':speed,'windows':','.join(map(str,config.get('windows',[15,60,1440]))),'workers':config.get('workers',1),'fault':config.get('fault','none'),'role':'golden' if config.get('name')=='golden' else 'experiment','latency_groups':latency_summary,
                 'latency_scope':'final outputs; includes window/watermark wait; query-probe upper bound',
                 'sustained_capacity':False}
        (directory/'summary.json').write_text(json.dumps(summary,indent=2))
        return summary
    except Exception as e:
        summary={'run_id':run_id,'status':'INVALID' if 'INVALID' in str(e) else 'FAIL','error':str(e) or type(e).__name__,'total_s':time.monotonic()-started}
        (directory/'failure.txt').write_text(traceback.format_exc())
        (directory/'summary.json').write_text(json.dumps(summary,indent=2))
        if job_id:
            try:
                rest('/jobs/'+job_id,'PATCH',params={'mode':'cancel'})
            except Exception:
                pass
        return summary
    finally:
        resource_done.set()
        if resource_thread:
            resource_thread.join(25)
        completed.set()
        pool.shutdown(wait=True,cancel_futures=True)
        # Namespace data and source offsets are retained for review. Cleanup is an explicit separate operation.


def suite(config_path='configs/light.yaml',resume=False):
    config=yaml.safe_load(Path(config_path).read_text())
    root=Path(config.get('data','data'))
    dataset=json.loads((root/'manifest.json').read_text())
    code=hashlib.sha256()
    sources=sorted(Path('finstream').glob('*.py'))+sorted(Path('streaming').rglob('*.java'))+[Path('streaming/pom.xml')]
    for source in sources:
        code.update(str(source).encode());code.update(source.read_bytes())
    model_path=Path('artifacts/research/models.json')
    model_hash=hashlib.sha256(model_path.read_bytes()).hexdigest() if model_path.exists() else 'untrained'
    identity={'dataset':dataset['manifest_sha256'],'code':code.hexdigest(),'model':model_hash,'config':config}
    tag=hashlib.sha256(json.dumps(identity,sort_keys=True).encode()).hexdigest()[:12]
    directory=Path(config.get('results','results'))/('suite_'+tag)
    directory.mkdir(parents=True,exist_ok=True)
    (directory/'identity.json').write_text(json.dumps(identity,indent=2))
    replay_path=directory/'input.parquet'
    if not replay_path.exists():
        params=config.get('slice',{})
        beginning=int(dt.datetime.fromisoformat(params.get('start',dataset['start_utc'])).timestamp()*1e6)
        candidates=[]
        for metadata in directory.parent.glob('suite_*/input.json'):
            info=json.loads(metadata.read_text())
            if info.get('dataset_hash')==dataset['manifest_sha256'] and info.get('start_us')==beginning and info.get('minutes')==params.get('minutes',60) and info.get('trades_per_symbol_minute')==params.get('per_minute',20) and info.get('news_per_kind_slot')==params.get('per_slot',20):
                candidates.append((metadata,info))
        if candidates:
            from .download import digest
            metadata,slice_info=candidates[-1]
            original=metadata.with_suffix('.parquet')
            if digest(original)!=slice_info['input_sha256']:
                raise RuntimeError('Cached replay slice checksum mismatch')
            shutil.copyfile(original,replay_path)
            replay_path.with_suffix('.json').write_text(json.dumps(slice_info,indent=2))
        else:
            slice_info=make_slice(root,replay_path,**params)
    else:
        slice_info=json.loads(replay_path.with_suffix('.json').read_text())
    wait_health()
    rows=[]
    baseline=config.get('baseline',{})
    configurations=[{'name':'golden',**baseline}]
    matrix=[]
    for changes in config.get('experiments',[]):
        for repeat in range(config.get('repeat',1)):
            matrix.append({'name':changes['name']+'_'+str(repeat+1),**baseline,**changes})
    random.Random(config.get('seed',42)).shuffle(matrix)
    configurations+=matrix
    for cfg in configurations:
        cfg['partitions']=config.get('partitions',8)
        cfg['data']=str(root)
        name=cfg['name']
        run_dir=directory/(name+'_'+tag[:6])
        if resume and (run_dir/'summary.json').exists():
            old=json.loads((run_dir/'summary.json').read_text())
            if old['status']=='PASS':
                rows.append(old)
                continue
        if run_dir.exists():
            run_dir=directory/(name+'_'+tag[:6]+'_a'+uuid.uuid4().hex[:4])
        print(f'RUN {name} {cfg}',flush=True)
        result=run_one(cfg,replay_path,slice_info,run_dir)
        rows.append(result)
        print(json.dumps(result),flush=True)
        if config.get('cleanup_after_pass',False) and result['status']=='PASS':
            cleanup(result['run_id'])
        fields=sorted({k for row in rows for k in row if k!='latency_groups'})
        with (directory/'summary.csv').open('w') as out:
            writer=csv.DictWriter(out,fieldnames=fields,extrasaction='ignore')
            writer.writeheader();writer.writerows(rows)
        if name=='golden' and result['status']!='PASS':
            raise RuntimeError(f'Golden gate failed: {run_dir}')
    report={'suite':str(directory),'runs':rows,'dataset_hash':dataset['manifest_sha256'],
            'scope':'Light bounded replay on a deterministic real-data slice; full scale matrix requires server.'}
    groups={}
    for row in rows:
        key=json.dumps({k:row.get(k) for k in ['sink','window','windows','parallelism','speed','workers','fault']},sort_keys=True)
        groups.setdefault(key,[]).append(row)
    aggregates=[]
    for key,group in groups.items():
        values=[r['bounded_records_per_s'] for r in group if r['status']=='PASS']
        aggregates.append({'group':key,'runs':len(group),'pass':len(values),'failed_or_invalid':sum(r['status']!='PASS' for r in group),
            'bounded_q_median':float(np.median(values)) if values else None,'bounded_q_min':min(values) if values else None,'bounded_q_max':max(values) if values else None})
    (directory/'aggregates.json').write_text(json.dumps(aggregates,indent=2))
    (directory/'report.json').write_text(json.dumps(report,indent=2))
    html='<meta charset="utf-8"><title>FinStream benchmark</title><h1>FinStream benchmark</h1><p>'+report['scope']+'</p><pre>'+json.dumps(rows,indent=2)+'</pre>'
    (directory/'report.html').write_text(html)
    return report


def cleanup(run_id):
    """Explicit per-run cleanup. Shared dataset, raw files and oracle evidence are retained."""
    from confluent_kafka.admin import AdminClient
    db=namespace(run_id)
    admin=AdminClient({'broker.address.family':'v4','bootstrap.servers':os.getenv('KAFKA_BOOTSTRAP','127.0.0.1:19092')})
    from confluent_kafka import KafkaException,KafkaError
    for future in admin.delete_topics(['fs_'+run_id,'fs_'+run_id+'_out','fs_'+run_id+'_out_late','fs_'+run_id+'_out_research']).values():
        try:
            future.result(60)
        except KafkaException as exc:
            if exc.args[0].code()!=KafkaError.UNKNOWN_TOPIC_OR_PART:
                raise
    ch(f'DROP DATABASE IF EXISTS {db}')
    from .services import catalog,init_s3
    cat=catalog()
    from pyiceberg.exceptions import NoSuchNamespaceError
    try:
        for table in cat.list_tables(db):
            cat.purge_table(table)
        cat.drop_namespace(db)
    except NoSuchNamespaceError:
        pass
    import re
    for job_path in Path('results').glob(f'suite_*/{run_id}/job.json'):
        job_id=json.loads(job_path.read_text()).get('job_id','')
        if re.fullmatch('[0-9a-f]{32}',job_id):
            fs=init_s3()
            checkpoint_path='finstream/checkpoints/'+job_id
            if fs.get_file_info(checkpoint_path).type.name!='NotFound':
                fs.delete_dir(checkpoint_path)
