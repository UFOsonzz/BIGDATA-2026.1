import argparse
import json


def preflight(config='configs/remote.yaml'):
    """Checks that do not run the pipeline: services reachable, capacity for the largest experiment, free disk."""
    import shutil
    from pathlib import Path
    import yaml
    from . import cluster
    from .harness import expand
    from .services import wait_health
    cfg = yaml.safe_load(Path(config).read_text())
    phases = expand(cfg)
    runs = [r for p in phases for r in p['runs']]
    report = {'platform':cluster.name(),'runs':len(runs),'phases':[{'name':p['name'],'runs':len(p['runs'])} for p in phases]}
    wait_health(60)
    report['health'] = 'ok'
    budget = cluster.worker_budget()
    need = max((int(r.get('workers') or 1) for r in runs), default=1)
    report['worker_budget'] = budget
    report['max_workers_requested'] = need
    report['partitions'] = cfg.get('partitions',16)
    report['max_parallelism'] = max((int(r.get('parallelism',1)) for r in runs), default=1)
    usage = shutil.disk_usage(cfg.get('results','results') if Path(cfg.get('results','results')).exists() else '.')
    report['free_disk_gb'] = usage.free/1e9
    problems = []
    if need > budget.get('max_dedicated_workers',need):
        problems.append(f"{need} workers requested, cluster budget {budget.get('max_dedicated_workers')}")
    if report['max_parallelism'] > report['partitions']:
        problems.append('parallelism exceeds input partitions')
    if usage.free < float(cfg.get('min_free_disk_gb',50))*1e9:
        problems.append(f"free disk {usage.free/1e9:.0f} GB < min_free_disk_gb")
    report['problems'] = problems
    report['status'] = 'PASS' if not problems else 'FAIL'
    return report


def main():
    p=argparse.ArgumentParser(description='FinStream reproducible research and streaming benchmark')
    sub=p.add_subparsers(dest='command',required=True)
    d=sub.add_parser('download');d.add_argument('--target-gb',type=float,default=24);d.add_argument('--start',default='2025-06-01');d.add_argument('--workers',type=int,default=10)
    n=sub.add_parser('prepare');n.add_argument('--memory',default=None);n.add_argument('--threads',type=int,default=None)
    b=sub.add_parser('suite');b.add_argument('--config',default='configs/remote.yaml');b.add_argument('--resume',action='store_true')
    b.add_argument('--only',default=None,help='glob over experiment names, e.g. "scale_*"')
    f=sub.add_parser('preflight');f.add_argument('--config',default='configs/remote.yaml')
    sub.add_parser('research')
    sub.add_parser('audit')
    k=sub.add_parser('lake-load');k.add_argument('--limit-files',type=int,default=0);k.add_argument('--workers',type=int,default=8)
    k.add_argument('--no-verify-sha',dest='verify_sha',action='store_false')
    g=sub.add_parser('gold');g.add_argument('run_id');g.add_argument('--no-iceberg',dest='iceberg',action='store_false')
    e=sub.add_parser('emerging');e.add_argument('run_id');e.add_argument('--window',type=int,default=60);e.add_argument('--as-of',type=int,default=2**62);e.add_argument('--k',type=int,default=10)
    l=sub.add_parser('live');l.add_argument('--topic',default='fs_live');l.add_argument('--once',action='store_true')
    c=sub.add_parser('cleanup');c.add_argument('run_id')
    a=vars(p.parse_args());command=a.pop('command')
    if command=='download':
        from .download import download
        result=download(**a);print(json.dumps({k:v for k,v in result.items() if k!='files'},indent=2))
    elif command=='prepare':
        from .prepare import prepare
        prepare(**a)
    elif command=='suite':
        from .harness import suite
        result=suite(a['config'],a['resume'],a['only'])
        if any(r.get('status')!='PASS' for r in result['runs']):
            raise SystemExit(2)
    elif command=='preflight':
        result=preflight(a['config']);print(json.dumps(result,indent=2,default=str))
        if result['status']!='PASS':
            raise SystemExit(2)
    elif command=='research':
        from .research import research
        research()
    elif command=='lake-load':
        from .lake import lake_load
        result=lake_load(**a);print(json.dumps(result,indent=2))
        if result['status']!='PASS':
            raise SystemExit(2)
    elif command=='gold':
        from .gold import build_gold
        result=build_gold(**a);print(json.dumps(result,indent=2))
        if result['status']!='PASS':
            raise SystemExit(2)
    elif command=='emerging':
        from .api import top_emerging_topics
        print(json.dumps(top_emerging_topics(a['run_id'],a['window'],a['as_of'],a['k']),indent=2))
    elif command=='live':
        from .live import live
        live(**a)
    elif command=='audit':
        from .audit import audit
        print(json.dumps(audit(),indent=2))
    elif command=='cleanup':
        from .harness import cleanup
        cleanup(a['run_id'])


if __name__=='__main__':
    main()
