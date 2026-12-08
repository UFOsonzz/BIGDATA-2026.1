"""Worker-count configuration with an explicit resource budget, and resource observations during a run."""
import json
import os
from pathlib import Path
import threading
import time

import requests

from . import cluster


def flink(path, timeout=30):
    response = requests.get(os.getenv('FLINK_URL','http://localhost:8081')+path, timeout=timeout)
    response.raise_for_status()
    return response.json()


def registered_taskmanagers():
    return flink('/taskmanagers').get('taskmanagers',[])


def configure_workers(config):
    """Scale TaskManagers to the requested count and wait until exactly that many are registered with free slots.

    A worker is one TaskManager pod (Kubernetes) or container (Compose) with a fixed CPU/memory request. Requests
    beyond the dedicated capacity of the worker pool are INVALID unless the experiment is explicitly marked
    oversubscribed (then it is a diagnostic, not a scale-out result).
    """
    workers = config.get('workers')
    budget = cluster.worker_budget()
    if workers is None:
        return {'note':'worker count unchanged','budget':budget,'taskmanagers':len(registered_taskmanagers())}
    workers = int(workers)
    oversubscribed = workers > budget.get('max_dedicated_workers',0)
    if oversubscribed and not config.get('oversubscribe',False):
        raise RuntimeError(f"INVALID resource budget: {workers} dedicated workers requested; capacity={budget.get('max_dedicated_workers')}")
    slots = int(config.get('slots_per_worker',1))
    if int(config.get('parallelism',workers)) > workers*slots:
        raise RuntimeError(f'INVALID: parallelism {config.get("parallelism")} exceeds {workers} workers x {slots} slots')
    started = time.monotonic()
    cluster.scale_workers(workers)
    deadline = started+float(config.get('scale_timeout_s',900))
    last = None
    stable_since = None
    while time.monotonic() < deadline:
        pods = [p for p in cluster.taskmanager_pods() if not p['deleting']]
        running = [p for p in pods if p['phase']=='Running']
        tms = registered_taskmanagers()
        free = sum(t.get('freeSlots',0) for t in tms)
        last = {'pods':len(pods),'running_pods':len(running),'registered':len(tms),'free_slots':free}
        if len(pods)==workers and len(running)==workers and len(tms)==workers and free>=workers*slots:
            stable_since = stable_since or time.monotonic()
            # Wait for heartbeats to settle so removed TaskManagers are no longer listed.
            if time.monotonic()-stable_since >= 10:
                break
        else:
            stable_since = None
        time.sleep(2)
    else:
        raise RuntimeError(f'INVALID: {workers} TaskManagers not ready before timeout; last={last}')
    return {'workers':workers,'slots_per_worker':slots,'oversubscribed':oversubscribed,
            'ready_seconds':time.monotonic()-started,'pods':cluster.taskmanager_pods(),
            'taskmanagers':[{k:t.get(k) for k in ('id','slotsNumber','freeSlots','hardware')} for t in registered_taskmanagers()],
            'budget':budget,
            'scope':'dedicated pods/nodes' if cluster.is_k8s() and not oversubscribed else
                    'oversubscribed diagnostic' if oversubscribed else 'single host; storage/memory bandwidth shared'}


def observe_resources(directory, done:threading.Event, interval_s=5):
    directory = Path(directory)
    with (directory/'resources.jsonl').open('w') as out:
        while not done.is_set():
            row = {'wall_ms':time.time_ns()//1_000_000}
            try:
                row['platform'] = cluster.resource_snapshot()
            except Exception as e:
                row['platform_error'] = str(e)
            try:
                jvm = []
                for tm in registered_taskmanagers():
                    metrics = flink(f"/taskmanagers/{tm['id']}/metrics?get=Status.JVM.CPU.Load,Status.JVM.Memory.Heap.Used,Status.JVM.Memory.Heap.Max,Status.Flink.Memory.Managed.Used",timeout=10)
                    jvm.append({'id':tm['id'],**{m['id']:m.get('value') for m in metrics}})
                row['taskmanagers'] = jvm
            except Exception as e:
                row['flink_error'] = str(e)
            out.write(json.dumps(row)+'\n')
            out.flush()
            done.wait(interval_s)
