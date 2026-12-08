import argparse
import json


def main():
    p=argparse.ArgumentParser(description='FinStream reproducible research and bounded streaming benchmark')
    sub=p.add_subparsers(dest='command',required=True)
    d=sub.add_parser('download');d.add_argument('--target-gb',type=float,default=24);d.add_argument('--start',default='2025-06-01');d.add_argument('--workers',type=int,default=10)
    n=sub.add_parser('prepare');n.add_argument('--memory',default='2GB');n.add_argument('--threads',type=int,default=2)
    b=sub.add_parser('suite');b.add_argument('--config',default='configs/light.yaml');b.add_argument('--resume',action='store_true')
    sub.add_parser('research')
    sub.add_parser('audit')
    k=sub.add_parser('lake-load');k.add_argument('--limit-files',type=int,default=0)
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
        result=suite(a['config'],a['resume'])
        if any(r['status']!='PASS' for r in result['runs']):
            raise SystemExit(2)
    elif command=='research':
        from .research import research
        research()
    elif command=='lake-load':
        from .lake import lake_load
        print(json.dumps(lake_load(**a)))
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
