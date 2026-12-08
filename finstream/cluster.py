"""Deployment backend used by the harness: Kubernetes (distributed runs) or Docker Compose (local development).

Select with FINSTREAM_PLATFORM=k8s|compose. On Kubernetes the harness runs inside the cluster (runner pod) and
uses kubectl with a namespaced service account; nothing here assumes a particular cloud.
"""
import json
import os
import re
import subprocess
import time

NAMESPACE = os.getenv('FINSTREAM_NAMESPACE','finstream')
TM_DEPLOYMENT = os.getenv('FINSTREAM_TM_DEPLOYMENT','flink-taskmanager')
JM_DEPLOYMENT = os.getenv('FINSTREAM_JM_DEPLOYMENT','flink-jobmanager')
WORKER_POOL_LABEL = os.getenv('FINSTREAM_WORKER_LABEL','finstream.io/pool=flink')


def name():
    return os.getenv('FINSTREAM_PLATFORM','compose')


def is_k8s():
    return name() in ('k8s','kubernetes')


def _run(args, binary=False, timeout=120, check=True):
    result = subprocess.run(args, capture_output=True, timeout=timeout, text=not binary)
    if check and result.returncode:
        raise RuntimeError(f"{' '.join(args[:6])}... failed: {result.stderr if not binary else result.stderr.decode(errors='replace')}")
    return result


def kubectl(*args, binary=False, timeout=120, check=True):
    return _run(['kubectl','-n',NAMESPACE,*args], binary=binary, timeout=timeout, check=check)


def compose(*args, binary=False, timeout=120, check=True):
    return _run(['docker','compose',*args], binary=binary, timeout=timeout, check=check)


def jar_bytes():
    path = '/opt/flink/usrlib/finstream.jar'
    if is_k8s():
        return kubectl('exec',f'deploy/{JM_DEPLOYMENT}','--','cat',path,binary=True,timeout=300).stdout
    return compose('exec','-T','jobmanager','cat',path,binary=True,timeout=300).stdout


def _quantity(value):
    """Kubernetes CPU/memory quantity to cores/bytes."""
    value = str(value)
    units = {'m':1e-3,'Ki':2**10,'Mi':2**20,'Gi':2**30,'Ti':2**40,'K':1e3,'M':1e6,'G':1e9,'T':1e12}
    match = re.fullmatch(r'([0-9.]+)([A-Za-z]*)', value)
    if not match:
        raise ValueError(value)
    number, unit = match.groups()
    return float(number)*units.get(unit,1.)


def taskmanager_pods():
    if is_k8s():
        data = json.loads(kubectl('get','pods','-l','app=flink,component=taskmanager','-o','json').stdout)
        return sorted([{'name':p['metadata']['name'],'node':p['spec'].get('nodeName'),'phase':p['status'].get('phase'),
                        'deleting':'deletionTimestamp' in p['metadata']} for p in data['items']], key=lambda x:x['name'])
    ids = compose('ps','-q','taskmanager').stdout.split()
    return [{'name':i,'node':'localhost','phase':'Running','deleting':False} for i in sorted(ids)]


def worker_budget():
    """Per-worker request and schedulable capacity of the worker pool."""
    if is_k8s():
        deploy = json.loads(kubectl('get','deployment',TM_DEPLOYMENT,'-o','json').stdout)
        container = deploy['spec']['template']['spec']['containers'][0]
        requests = container.get('resources',{}).get('requests',{})
        cpu = _quantity(requests.get('cpu','1')); memory = _quantity(requests.get('memory','2Gi'))
        nodes = json.loads(_run(['kubectl','get','nodes','-l',WORKER_POOL_LABEL,'-o','json']).stdout)['items']
        node_rows = [{'name':n['metadata']['name'],'cpu':_quantity(n['status']['allocatable']['cpu']),
                      'memory':_quantity(n['status']['allocatable']['memory']),
                      'instance_type':n['metadata'].get('labels',{}).get('node.kubernetes.io/instance-type')} for n in nodes]
        autoscale_max = int(os.getenv('FINSTREAM_WORKER_NODES_MAX', '0') or 0)
        anti_affinity = os.getenv('FINSTREAM_ONE_WORKER_PER_NODE','true') == 'true'
        # An autoscaled pool may currently have no node; one worker per node is then still known.
        per_node = min((int(n['cpu']//cpu) for n in node_rows), default=1 if anti_affinity and autoscale_max else 0)
        if anti_affinity:
            per_node = min(per_node, 1)
        capacity = per_node*max(len(node_rows), autoscale_max)
        # Single-host clusters: the infrastructure shares the node, so the deploy script states the worker budget.
        cap = int(os.getenv('FINSTREAM_MAX_WORKERS','0') or 0)
        if cap:
            capacity = min(capacity, cap)
        return {'platform':'kubernetes','worker_cpu':cpu,'worker_memory':memory,'worker_nodes':node_rows,
                'workers_per_node':per_node,'autoscale_max_nodes':autoscale_max,'max_dedicated_workers':capacity,
                'one_worker_per_node':anti_affinity}
    cpus = os.cpu_count() or 1
    try:
        memory = os.sysconf('SC_PAGE_SIZE')*os.sysconf('SC_PHYS_PAGES')
    except (ValueError, OSError):
        memory = 0
    reserved = int(os.getenv('FINSTREAM_RESERVED_CORES','2'))
    return {'platform':'compose','host_cpus':cpus,'host_memory':memory,'max_dedicated_workers':max(0,cpus-reserved),
            'scope':'single host: disk and memory bandwidth are shared'}


def scale_workers(workers):
    if is_k8s():
        kubectl('scale',f'deployment/{TM_DEPLOYMENT}',f'--replicas={int(workers)}')
    else:
        compose('up','-d','--no-deps','--scale',f'taskmanager={int(workers)}','taskmanager',timeout=300)


def kill(target):
    """Hard-kill one instance of a component. Returns evidence; the platform restarts it."""
    wall = time.time_ns()//1_000_000
    if is_k8s():
        if target == 'taskmanager':
            pods = [p for p in taskmanager_pods() if p['phase']=='Running' and not p['deleting']]
            if not pods:
                raise RuntimeError('No running TaskManager pod to kill')
            victim = pods[0]['name']
        elif target == 'clickhouse':
            victim = 'clickhouse-0'
        elif target == 'kafka':
            victim = 'kafka-0'
        else:
            raise ValueError(target)
        # Forced deletion: no graceful shutdown, the controller recreates the pod (process + container lost).
        kubectl('delete','pod',victim,'--grace-period=0','--force','--wait=false')
        return {'platform':'kubernetes','target':target,'victim':victim,'kill_ms':wall,'method':'pod force-delete'}
    service = {'taskmanager':'taskmanager','clickhouse':'clickhouse','kafka':'kafka'}[target]
    ids = compose('ps','-q',service).stdout.split()
    if not ids:
        raise RuntimeError('Fault target is not running: '+service)
    victim = sorted(ids)[0]
    _run(['docker','kill','-s','SIGKILL',victim])
    return {'platform':'compose','target':target,'victim':victim,'kill_ms':wall,'method':'SIGKILL container','restart':'docker start after 5s'}


def restart_after_kill(evidence, delay_s=5):
    """Compose has no controller; Kubernetes restarts the pod itself."""
    if evidence.get('platform') == 'compose':
        time.sleep(delay_s)
        _run(['docker','start',evidence['victim']])


def resource_snapshot():
    """CPU/memory per pod/container; Kubernetes uses metrics-server (kubectl top), Compose uses docker stats."""
    if is_k8s():
        result = kubectl('top','pods','--containers','--no-headers',check=False,timeout=30)
        rows = []
        for line in result.stdout.splitlines():
            parts = line.split()
            if len(parts) >= 4:
                rows.append({'pod':parts[0],'container':parts[1],'cpu_cores':_quantity(parts[2]),'memory_bytes':_quantity(parts[3])})
        return {'rows':rows,'error':result.stderr.strip() if result.returncode else ''}
    ids = compose('ps','-q',check=False).stdout.split()
    if not ids:
        return {'rows':[],'error':'no containers'}
    result = _run(['docker','stats','--no-stream','--format','{{json .}}',*ids],check=False,timeout=30)
    return {'rows':[json.loads(s) for s in result.stdout.splitlines() if s.startswith('{')],'error':result.stderr}
