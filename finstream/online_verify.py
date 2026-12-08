"""SQL oracle for online features and outcome labels, plus independent coefficient evaluation."""
import json
from pathlib import Path

from .prepare import connection,sqlstr
from .research import build_features,NEWS,MARKET


def same(a,b,tolerance=1e-8):
    if a is None or b is None:
        return a is None and b is None
    return abs(a-b)<=tolerance*max(1,abs(a))


def verify_online(root,input_path,directory,slice_info,cache=None):
    out=Path(cache) if cache else Path(directory).parent/'online_oracle_cache';out.mkdir(parents=True,exist_ok=True)
    if not (out/'features.parquet').exists():
        build_features(root,out,input_path,(slice_info['start_us'],slice_info['cutoff_us']))
    con=connection()
    frame=con.execute(f'SELECT * FROM read_parquet({sqlstr(out/"features.parquet")})').fetchdf()
    con.close()
    expected={(r.symbol,int(r.t),int(r.horizon_minutes)):r for r in frame.itertuples()}
    observed=json.loads((Path(directory)/'online_research.json').read_text())
    differences=[]
    signal_keys=set()
    models_path=Path('artifacts/research/models.json')
    models=json.loads(models_path.read_text()) if models_path.exists() else {'models':[]}
    for record in observed:
        horizon=record.get('horizon_minutes',15)
        key=(record['symbol'],record['decision_us'],horizon)
        row=expected.get(key)
        if row is None:
            differences.append({'key':key,'reason':'unexpected_decision_or_horizon'});continue
        if record['kind']=='signal':
            signal_keys.add((key[0],key[1]))
            for name in NEWS+MARKET:
                import pandas as pd
                value=getattr(row,name);value=None if pd.isna(value) else float(value)
                if not same(value,record['features'].get(name)):
                    differences.append({'key':key,'field':name,'expected':value,'observed':record['features'].get(name)})
            if record['status']=='predicted':
                model=next(m for m in models['models'] if m['model']=='M3' and m['horizon']==15 and m['target']=='target_return')
                pred=model['intercept']+sum(c*(float(getattr(row,f))-mu)/scale for f,mu,scale,c in zip(model['features'],model['mean'],model['scale'],model['coef']))
                if not same(pred,record.get('prediction')):
                    differences.append({'key':key,'field':'prediction','expected':pred,'observed':record.get('prediction')})
        else:
            import pandas as pd
            for field,column in [('return','target_return'),('realized_volatility','target_volatility')]:
                value=getattr(row,column);value=None if pd.isna(value) else float(value)
                if not same(value,record.get(field)):
                    differences.append({'key':key,'field':field,'expected':value,'observed':record.get(field)})
    expected_keys={(r.symbol,int(r.t)) for r in frame.itertuples() if r.horizon_minutes==15}
    for missing in expected_keys-signal_keys:
        differences.append({'key':missing,'reason':'missing_signal'})
    verdict={'status':'PASS' if not differences else 'FAIL','differences':differences[:100],
             'difference_count':len(differences),'signals':len(signal_keys),'output_records':len(observed),
             'scope':'Independent SQL availability features/outcomes and exported Ridge coefficient evaluation'}
    (Path(directory)/'online_verdict.json').write_text(json.dumps(verdict,indent=2))
    return verdict
