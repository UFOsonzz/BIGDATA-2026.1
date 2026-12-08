"""Explicit resource preflight and cgroup observations for single-host experiments."""
import json
import os
from pathlib import Path
import subprocess
import threading
import time


def topology():
    cpus=[]
    for line in subprocess.check_output(['lscpu','-p=CPU,CORE,SOCKET'],text=True).splitlines():
        if line.startswith('#'):
            continue
        cpu,core,socket=map(int,line.split(','))
        if cpu in os.sched_getaffinity(0):
            cpus.append({'cpu':cpu,'core':core,'socket':socket})
    chosen={}
    for c in cpus:
        chosen.setdefault((c['socket'],c['core']),c['cpu'])
    meminfo={line.split(':')[0]:int(line.split()[1])*1024 for line in Path('/proc/meminfo').read_text().splitlines()}
    return {'logical':cpus,'physical_representatives':list(chosen.values()),'memory_available':meminfo['MemAvailable'],
            'memory_total':meminfo['MemTotal']}


def configure_workers(config):
    workers=config.get('workers')
    if workers is None:
        return {'note':'No worker-count experiment; existing local cluster used','topology':topology()}
    resources=topology()
    cores_per_tm=int(config.get('cores_per_worker',1));reserved=int(config.get('reserved_cores',2))
    cpus=resources['physical_representatives']
    if workers*cores_per_tm+reserved>len(cpus):
        raise RuntimeError(f'INVALID resource budget: {workers} workers need {workers*cores_per_tm+reserved} physical cores; available={len(cpus)}')
    if workers*2*1024**3+4*1024**3>resources['memory_total']:
        raise RuntimeError('INVALID resource budget: insufficient RAM for workers + infrastructure')
    subprocess.run(['docker','compose','up','-d','--no-deps','--scale',f'taskmanager={workers}','taskmanager'],check=True,capture_output=True)
    ids=subprocess.check_output(['docker','compose','ps','-q','taskmanager'],text=True).split()
    mapping={}
    for i,container in enumerate(ids):
        assigned=cpus[reserved+i*cores_per_tm:reserved+(i+1)*cores_per_tm]
        subprocess.run(['docker','update','--cpuset-cpus',','.join(map(str,assigned)),container],check=True,capture_output=True)
        mapping[container]=assigned
    infra=','.join(map(str,cpus[:reserved]))
    for service in ['kafka','minio','clickhouse','jobmanager']:
        for container in subprocess.check_output(['docker','compose','ps','-q',service],text=True).split():
            subprocess.run(['docker','update','--cpuset-cpus',infra,container],check=True,capture_output=True)
    return {'workers':workers,'worker_cpus':mapping,'infrastructure_cpus':infra,'topology':resources,
            'scope':'Single-host process scale-out; disk and memory bandwidth remain shared'}


def observe_resources(directory,done:threading.Event):
    directory=Path(directory)
    ids=subprocess.check_output(['docker','compose','ps','-q'],text=True).split()
    with (directory/'resources.jsonl').open('w') as out:
        while not done.is_set():
            result=subprocess.run(['docker','stats','--no-stream','--format','{{json .}}',*ids],capture_output=True,text=True,timeout=20)
            out.write(json.dumps({'wall_ms':time.time_ns()//1000000,'stats':[json.loads(s) for s in result.stdout.splitlines() if s.startswith('{')],'error':result.stderr})+'\n')
            out.flush()
            done.wait(5)
