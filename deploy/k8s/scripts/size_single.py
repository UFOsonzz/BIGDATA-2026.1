"""Size the single-host overlay and the benchmark suite from the host's CPU/RAM/disk.

python size_single.py CPUS MEM_GIB DISK_GB -> writes deploy/k8s/overlays/single/sizes.yaml and configs/single.yaml
Infrastructure (Kafka x3, MinIO, ClickHouse, JobManager, monitoring, runner) gets a fixed share first; the rest is
cut into TaskManagers of TM_CPU exclusive cores. Worker levels are powers of two up to that budget (plus the budget).
"""
import copy
import json
import sys
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[3]
TM_CPU, SLOTS = 2, 2


def plan(cpus, mem_gib, disk_gb):
    big = mem_gib >= 96
    small = cpus < 16 or mem_gib < 48
    # (vCPU request, memory GiB) reserved per component before TaskManagers are carved out.
    infra = {
        'system': (1.0, 2.0),                                   # kubelet reservation + OS
        'kafka': (3*(0.25 if small else 0.75), 3*(1.5 if small else 4 if big else 2.5)),
        'minio': (0.25 if small else 0.5, 1.0 if small else 1.5),
        'clickhouse': (0.5 if small else 1.5, 2 if small else 8 if big else 4),
        'jobmanager': (0.25 if small else 0.5, 1.5 if small else 2),
        'monitoring': (0.25 if small else 0.5, 1 if small else 2),
        'runner': (1.0 if small else 2.0, min(48, max(6 if small else 8, int(mem_gib*0.25)))),
    }
    infra_cpu = sum(c for c, _ in infra.values()); infra_mem = sum(m for _, m in infra.values())
    tm_mem = 8 if big else 4 if small else 6
    workers = int(min((cpus-infra_cpu)//TM_CPU, (mem_gib-infra_mem)//tm_mem))
    if workers < 2:
        raise SystemExit(f'host too small: {cpus} vCPU / {mem_gib} GiB leaves {workers} workers')
    levels = sorted({w for w in (1, 2, 4, 8, 16) if w <= workers} | {workers})
    return infra, tm_mem, workers, levels


def sizes_yaml(infra, tm_mem, workers, mem_gib, cpus):
    kafka_mem = infra['kafka'][1]/3
    runner_mem = infra['runner'][1]
    ch_mem = infra['clickhouse'][1]
    tm_process_mib = int(tm_mem*1024-512)
    flink = (ROOT/'deploy/k8s/base/flink.yaml').read_text()
    props = yaml.safe_load(flink.split('---')[0])['data']['FLINK_PROPERTIES']
    props = props.replace('taskmanager.memory.process.size: 10g', f'taskmanager.memory.process.size: {tm_process_mib}m')
    props = props.replace('jobmanager.memory.process.size: 3g', f"jobmanager.memory.process.size: {int(infra['jobmanager'][1]*1024-256)}m")
    docs = [
        {'apiVersion':'v1','kind':'ConfigMap','metadata':{'name':'kafka-env'},
         'data':{'KAFKA_HEAP_OPTS':f'-Xms{int(kafka_mem*1024*0.5)}m -Xmx{int(kafka_mem*1024*0.5)}m'}},
        {'apiVersion':'apps/v1','kind':'StatefulSet','metadata':{'name':'kafka'},'spec':{'template':{'spec':{'containers':[
            {'name':'kafka','resources':{'requests':{'cpu':f"{int(infra['kafka'][0]/3*1000)}m",'memory':f'{kafka_mem}Gi'},'limits':{'memory':f'{kafka_mem}Gi'}}}]}}}},
        {'apiVersion':'v1','kind':'ConfigMap','metadata':{'name':'minio-env'},'data':{'MINIO_REPLICAS':'1'}},
        {'apiVersion':'apps/v1','kind':'StatefulSet','metadata':{'name':'minio'},'spec':{'replicas':1,'template':{'spec':{'containers':[
            {'name':'minio','resources':{'requests':{'cpu':f"{int(infra['minio'][0]*1000)}m",'memory':'768Mi'},'limits':{'memory':f"{infra['minio'][1]}Gi"}}}]}}}},
        {'apiVersion':'apps/v1','kind':'StatefulSet','metadata':{'name':'clickhouse'},'spec':{'template':{'spec':{'containers':[
            {'name':'clickhouse','resources':{'requests':{'cpu':f"{int(infra['clickhouse'][0]*1000)}m",'memory':f'{ch_mem}Gi'},'limits':{'memory':f'{ch_mem}Gi'}}}]}}}},
        {'apiVersion':'v1','kind':'ConfigMap','metadata':{'name':'flink-config'},'data':{'FLINK_PROPERTIES':props}},
        {'apiVersion':'apps/v1','kind':'Deployment','metadata':{'name':'flink-jobmanager'},'spec':{'template':{'spec':{'containers':[
            {'name':'jobmanager','resources':{'requests':{'cpu':f"{int(infra['jobmanager'][0]*1000)}m",'memory':f"{infra['jobmanager'][1]}Gi"},'limits':{'memory':f"{infra['jobmanager'][1]}Gi"}}}]}}}},
        # Guaranteed QoS (requests == limits, integer CPU): exclusive cores under the static CPU manager.
        {'apiVersion':'apps/v1','kind':'Deployment','metadata':{'name':'flink-taskmanager'},'spec':{'template':{'spec':{'containers':[
            {'name':'taskmanager','resources':{'requests':{'cpu':str(TM_CPU),'memory':f'{tm_mem}Gi'},
                                               'limits':{'cpu':str(TM_CPU),'memory':f'{tm_mem}Gi'}}}]}}}},
        {'apiVersion':'v1','kind':'ConfigMap','metadata':{'name':'runner-env'},'data':{
            'FINSTREAM_DUCKDB_MEMORY':f'{int(runner_mem*0.6)}GB','FINSTREAM_DUCKDB_THREADS':str(max(2,min(8,cpus//2))),
            'FINSTREAM_ONE_WORKER_PER_NODE':'false','FINSTREAM_WORKER_NODES_MAX':'0','FINSTREAM_MAX_WORKERS':str(workers),
            'KAFKA_REPLICATION':'3'}},
        {'apiVersion':'apps/v1','kind':'Deployment','metadata':{'name':'finstream-runner'},'spec':{'template':{'spec':{'containers':[
            {'name':'runner','resources':{'requests':{'cpu':str(infra['runner'][0]),'memory':f'{runner_mem}Gi'},'limits':{'memory':f'{runner_mem}Gi'}}},
            {'name':'api','resources':{'requests':{'cpu':'100m','memory':'512Mi'},'limits':{'memory':'1Gi'}}}]}}}},
        {'apiVersion':'apps/v1','kind':'Deployment','metadata':{'name':'prometheus'},'spec':{'template':{'spec':{'containers':[
            {'name':'prometheus','resources':{'requests':{'cpu':'250m','memory':'1Gi'},'limits':{'memory':'1536Mi'}}}]}}}},
    ]
    return '\n---\n'.join(yaml.safe_dump(d, sort_keys=False) for d in docs)


def suite(levels, workers, disk_gb):
    config = yaml.safe_load((ROOT/'configs/remote.yaml').read_text())
    ref = max(levels)
    config['partitions'] = 16 if ref*SLOTS <= 16 else 32
    config['replication'] = 3
    config['min_free_disk_gb'] = max(50, int(disk_gb*0.15))
    config['baseline'].update({'workers':ref,'slots_per_worker':SLOTS,'parallelism':ref*SLOTS})
    for phase in config['phases']:
        if phase['name'] == 'scale':
            phase['experiments'] = [{'name':f'scale_w{w}','workers':w,'parallelism':w*SLOTS} for w in levels]
        for e in phase['experiments']:
            if isinstance(e.get('rate'), dict):
                e['rate']['of'] = f'scale_w{ref}'
    header = ('# Generated by deploy/k8s/scripts/size_single.py for a single host: '
              f'{workers} TaskManagers of {TM_CPU} exclusive vCPU at most; worker levels {levels}.\n'
              '# Scale-out on one host shares memory bandwidth, disk and network; it is reported as single-host.\n')
    return header + yaml.safe_dump(config, sort_keys=False, width=140)


if __name__ == '__main__':
    cpus, mem_gib, disk_gb = int(sys.argv[1]), float(sys.argv[2]), float(sys.argv[3])
    infra, tm_mem, workers, levels = plan(cpus, mem_gib, disk_gb)
    (ROOT/'deploy/k8s/overlays/single/sizes.yaml').write_text(sizes_yaml(infra, tm_mem, workers, mem_gib, cpus))
    (ROOT/'configs/single.yaml').write_text(suite(levels, workers, disk_gb))
    print(json.dumps({'cpus':cpus,'mem_gib':mem_gib,'disk_gb':disk_gb,'tm_mem_gib':tm_mem,'max_workers':workers,'levels':levels,
                      'infra':infra}, indent=2))
