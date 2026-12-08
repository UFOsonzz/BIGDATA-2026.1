"""Chronological, purged Ridge experiments. Research features use availability time."""
import datetime as dt
import hashlib
import json
import math
from pathlib import Path

import numpy as np
from sklearn.linear_model import Ridge
from sklearn.metrics import mean_absolute_error,mean_squared_error
from sklearn.preprocessing import StandardScaler
from scipy.stats import spearmanr

from .prepare import connection,register,sqlstr

NEWS=['news_15','news_60','news_1440','tone_60','direct_60','indirect_60']
MARKET=['return_15','return_60','volatility_60','volume_60','trade_count_60']
# Features look back at most the longest news window (1440 minutes); decisions before that are warm-up.
WARMUP_US=1440*60_000000


def build_features(root,out,input_path=None,range_override=None):
    con=connection()
    if input_path is None:
        register(con,root)
    else:
        for kind in ('export','mentions','gkg','trades'):
            con.execute(f"CREATE VIEW {kind} AS SELECT * EXCLUDE(rn) FROM (SELECT *,row_number() OVER(PARTITION BY kind,id ORDER BY available_us,event_us,seq) rn FROM read_parquet({sqlstr(input_path)}) WHERE kind='{kind}') WHERE rn=1")
    manifest=json.loads((Path(root)/'manifest.json').read_text())
    start=int(dt.datetime.fromisoformat(manifest['start_utc']).timestamp()*1e6)
    end=int(dt.datetime.fromisoformat(manifest['end_utc_exclusive']).timestamp()*1e6)
    if range_override:
        start,end=range_override
    cached = input_path is None and (out/'bars_meta.json').exists() and json.loads((out/'bars_meta.json').read_text()).get('dataset_hash')==manifest['manifest_sha256']
    if cached:
        con.execute(f"CREATE TEMP TABLE market AS SELECT * FROM read_parquet({sqlstr(out/'bars.parquet')})")
    else:
        # Validate each immutable daily archive exactly, then prove daily ID ranges do not overlap.
        # This avoids a wide 83-million-row global sort while still checking duplicate semantics.
        if input_path is None:
            previous={}
            validation=[]
            for path in sorted((Path(root)/'silver/trades').glob('*.parquet')):
                symbol,n,unique,low,high=con.execute(f"SELECT any_value(symbol),count(*),count(DISTINCT trade_id),min(trade_id),max(trade_id) FROM read_parquet({sqlstr(path)})").fetchone()
                if n!=unique or (symbol in previous and low<=previous[symbol]):
                    raise RuntimeError('Trade IDs overlap or duplicate in '+str(path))
                previous[symbol]=high
                validation.append({'file':str(path),'symbol':symbol,'rows':n,'distinct_ids':unique,'min_id':low,'max_id':high})
            (out/'trade_identity.json').write_text(json.dumps(validation,indent=2))
            unique_source='trades'
        else:
            con.execute("""CREATE TEMP VIEW trades_unique AS SELECT * EXCLUDE(rn) FROM (
              SELECT *,row_number() OVER(PARTITION BY symbol,trade_id ORDER BY available_us,event_us) rn FROM trades) WHERE rn=1""")
            unique_source='trades_unique'
        con.execute(f"""CREATE TEMP TABLE bars AS SELECT symbol,((event_us//60000000)+1)*60000000 t,
            arg_min(price,(event_us,trade_id)) open,arg_max(price,(event_us,trade_id)) AS "close",
            max(price) high,min(price) low,sum(qty) volume,count(*) trade_count
          FROM {unique_source} GROUP BY symbol,t""")
        con.execute('''CREATE TEMP TABLE market AS SELECT *,ln(close/lag(close) OVER(PARTITION BY symbol ORDER BY t)) r,
          lag(t) OVER(PARTITION BY symbol ORDER BY t) prev_t FROM bars''')
        con.execute(f"COPY (SELECT * FROM market) TO {sqlstr(out/'bars.parquet')} (FORMAT PARQUET,COMPRESSION ZSTD)")
        (out/'bars_meta.json').write_text(json.dumps({'dataset_hash':manifest['manifest_sha256']}))
    con.execute('''CREATE TEMP TABLE news AS SELECT document,available_us,tone,themes,entities,id FROM (
       SELECT *,row_number() OVER(PARTITION BY document ORDER BY available_us,id) rn FROM gkg) WHERE rn=1''')
    con.execute('''CREATE TEMP TABLE exposures AS SELECT n.document,n.available_us,n.tone,s.symbol,
      CASE WHEN (s.symbol='BTCUSDT' AND regexp_matches(lower(entities||';'||themes||';'||document),'bitcoin|(^|[^a-z])btc([^a-z]|$)'))
          OR (s.symbol='ETHUSDT' AND regexp_matches(lower(entities||';'||themes||';'||document),'ethereum|(^|[^a-z])eth([^a-z]|$)'))
          OR (s.symbol='SOLUSDT' AND contains(lower(entities||';'||themes||';'||document),'solana')) THEN 1 ELSE 0 END direct,
      CASE WHEN regexp_matches(lower(themes),'crypto|monetary|interest_rate|central_bank') THEN 1 ELSE 0 END indirect
      FROM news n CROSS JOIN (VALUES ('BTCUSDT'),('ETHUSDT'),('SOLUSDT')) s(symbol)''')
    print('research: bars and first-seen article exposures ready',flush=True)
    # Range join is over news timestamps; closed market bars use exact timestamp joins and explicit coverage.
    con.execute(f'''CREATE TEMP TABLE decisions AS SELECT symbol,t FROM
      (VALUES ('BTCUSDT'),('ETHUSDT'),('SOLUSDT')) s(symbol),range({start+900_000000},{end+1},900000000) x(t)''')
    con.execute("""CREATE TEMP TABLE news_panes AS SELECT symbol,
      (((available_us-1)//900000000)+1)*900000000 t,count(*) n,
      sum(tone) tone_sum,count(tone) tone_count,sum(direct) direct_n,sum(indirect) indirect_n
      FROM exposures GROUP BY symbol,t""")
    con.execute("""CREATE TEMP TABLE attention AS SELECT d.symbol,d.t,
      coalesce(sum(CASE WHEN n.t>d.t-900000000 THEN n.n ELSE 0 END),0) news_15,
      coalesce(sum(CASE WHEN n.t>d.t-3600000000 THEN n.n ELSE 0 END),0) news_60,
      coalesce(sum(n.n),0) news_1440,
      coalesce(sum(CASE WHEN n.t>d.t-3600000000 THEN n.tone_sum ELSE 0 END)/
        nullif(sum(CASE WHEN n.t>d.t-3600000000 THEN n.tone_count ELSE 0 END),0),0) tone_60,
      coalesce(sum(CASE WHEN n.t>d.t-3600000000 THEN n.direct_n ELSE 0 END),0) direct_60,
      coalesce(sum(CASE WHEN n.t>d.t-3600000000 THEN n.indirect_n ELSE 0 END),0) indirect_60
      FROM decisions d LEFT JOIN news_panes n ON n.symbol=d.symbol AND n.t<=d.t
      AND n.t>d.t-86400000000 GROUP BY d.symbol,d.t""")
    con.execute('''CREATE TEMP TABLE context AS SELECT d.symbol,d.t,b.close price,
      ln(b.close/b15.close) return_15,ln(b.close/b60.close) return_60,
      CASE WHEN count(m.t)=60 THEN sqrt(sum(CASE WHEN m.prev_t=m.t-60000000 THEN m.r*m.r END)) END volatility_60,
      sum(m.volume) volume_60,sum(m.trade_count) trade_count_60,
      count(m.t)=60 market_60_complete
      FROM decisions d LEFT JOIN market b ON b.symbol=d.symbol AND b.t=d.t
      LEFT JOIN market b15 ON b15.symbol=d.symbol AND b15.t=d.t-900000000
      LEFT JOIN market b60 ON b60.symbol=d.symbol AND b60.t=d.t-3600000000
      LEFT JOIN market m ON m.symbol=d.symbol AND m.t<=d.t AND m.t>d.t-3600000000
      GROUP BY d.symbol,d.t,b.close,b15.close,b60.close''')
    queries=[]
    for horizon in (15,60,1440):
        queries.append(f'''SELECT a.*,c.* EXCLUDE(symbol,t),{horizon} horizon_minutes,
          ln(o.future_price/c.price) target_return,o.future_volatility target_volatility,
          CASE WHEN o.covered={horizon} THEN o.future_volume/(nullif(c.volume_60,0)*({horizon}/60.0)) END relative_volume,
          a.t+{horizon*60000000} outcome_time,
          (a.t-{start}>={WARMUP_US}) feature_warmup_ready
          FROM attention a JOIN context c USING(symbol,t)
          LEFT JOIN (SELECT d.symbol,d.t,max(f.close) future_price,
            CASE WHEN count(m.t)={horizon} AND bool_and(m.prev_t=m.t-60000000)
              THEN sqrt(sum(m.r*m.r)) END future_volatility,
            sum(m.volume) future_volume,count(m.t) covered
            FROM decisions d LEFT JOIN market f ON f.symbol=d.symbol AND f.t=d.t+{horizon*60000000}
            LEFT JOIN market m ON m.symbol=d.symbol AND m.t>d.t AND m.t<=d.t+{horizon*60000000}
            GROUP BY d.symbol,d.t) o USING(symbol,t)''')
    con.execute(f"COPY ({' UNION ALL '.join(queries)}) TO {sqlstr(out/'features.parquet')} (FORMAT PARQUET,COMPRESSION ZSTD)")
    # Match rates use semi joins, preventing mentions/GKG many-to-many fan-out.
    coverage=con.execute('''SELECT (SELECT count(*) FROM mentions) mentions,
      (SELECT count(*) FROM mentions m SEMI JOIN export e ON m.event_id=e.id) event_matches,
      (SELECT count(*) FROM mentions m SEMI JOIN gkg g ON m.document=g.document) document_matches''').fetchone()
    (out/'join_coverage.json').write_text(json.dumps(dict(zip(['mentions','event_matches','document_matches'],coverage)),indent=2))
    con.close()
    return manifest


def evaluate(root,out,manifest):
    con=connection()
    frame=con.execute(f'SELECT * FROM read_parquet({sqlstr(out/"features.parquet")}) ORDER BY t,symbol').fetchdf()
    con.close()
    days=manifest['days']
    n=len(days)
    train_day=days[max(1,int(n*.6))]
    test_day=days[min(n-1,max(2,int(n*.8)))]
    train_end=int(dt.datetime.fromisoformat(train_day).replace(tzinfo=dt.timezone.utc).timestamp()*1e6)
    val_end=int(dt.datetime.fromisoformat(test_day).replace(tzinfo=dt.timezone.utc).timestamp()*1e6)
    feature_start=int(dt.datetime.fromisoformat(manifest['start_utc']).timestamp()*1e6)+WARMUP_US
    frame=frame[frame.t>=feature_start]
    records=[]
    exports=[]
    predictions=[]
    paper_results=[]
    bars=con_bars(out)
    for horizon in (15,60,1440):
        for target in ['target_return','target_volatility']:
            subset=frame[(frame.horizon_minutes==horizon)&frame.market_60_complete].copy()
            subset=subset.replace([np.inf,-np.inf],np.nan).dropna(subset=NEWS+MARKET+[target])
            train=subset[(subset.t<train_end)&(subset.outcome_time<train_end)]
            valid=subset[(subset.t>=train_end)&(subset.t<val_end)&(subset.outcome_time<val_end)]
            test=subset[subset.t>=val_end]
            if min(len(train),len(valid),len(test))<10:
                records.append({'horizon':horizon,'target':target,'status':'INSUFFICIENT_DATA','train':len(train),'validation':len(valid),'test':len(test)})
                continue
            for name,columns in [('M0',[]),('M1',MARKET),('M2',NEWS),('M3',NEWS+MARKET)]:
                if columns:
                    scaler=StandardScaler().fit(train[columns])
                    x=scaler.transform(train[columns]);v=scaler.transform(valid[columns])
                    chosen=min([.1,1.,10.,100.],key=lambda alpha:mean_squared_error(valid[target],Ridge(alpha=alpha).fit(x,train[target]).predict(v)))
                    model=Ridge(alpha=chosen).fit(x,train[target])
                    pred=model.predict(scaler.transform(test[columns]))
                    export={'model':name,'horizon':horizon,'target':target,'features':columns,'mean':scaler.mean_.tolist(),
                            'scale':scaler.scale_.tolist(),'coef':model.coef_.tolist(),'intercept':float(model.intercept_),'alpha':chosen}
                    exports.append(export)
                else:
                    pred=np.full(len(test),train[target].mean() if target=='target_volatility' else 0.)
                for symbol in manifest['symbols']:
                    mask=(test.symbol==symbol).to_numpy();truth=test.loc[mask,target].to_numpy();p=pred[mask]
                    if len(truth)<2:
                        continue
                    ic=spearmanr(truth,p).statistic if np.std(p)>0 and np.std(truth)>0 else None
                    records.append({'status':'MEASURED','model':name,'asset':symbol,'horizon':horizon,'target':target,
                                    'train_n':len(train),'val_n':len(valid),'test_n':len(truth),
                                    'mae':mean_absolute_error(truth,p),'rmse':math.sqrt(mean_squared_error(truth,p)),
                                    'directional_accuracy':float(np.mean(np.sign(truth)==np.sign(p))) if target=='target_return' else None,
                                    'spearman_ic':float(ic) if ic is not None and np.isfinite(ic) else None})
                if target=='target_return' and horizon==15:
                    from .paper import paper_metrics
                    val_pred=model.predict(scaler.transform(valid[columns])) if columns else np.zeros(len(valid))
                    margins=[0.,0.001,0.002,0.005]
                    best=max(margins,key=lambda m:paper_metrics(list(zip(valid.iterrows(),val_pred)),bars,m)[0].get('cumulative_net_return',-1))
                    if columns:
                        export['signal_threshold']=0.0024+best
                    for slip in (0,2,5,10):
                        paper,_=paper_metrics(list(zip(test.iterrows(),pred)),bars,best,slippage_bps=slip)
                        paper_results.append({'model':name,**paper})
                    for (_,row),prediction in zip(test.iterrows(),pred):
                        predictions.append({'model':name,'symbol':row.symbol,'t':int(row.t),'prediction':float(prediction),
                                            'return':float(row[target])})
    (out/'model_metrics.json').write_text(json.dumps(records,indent=2,allow_nan=False))
    model_hash=hashlib.sha256(json.dumps(exports,sort_keys=True).encode()).hexdigest()
    (out/'models.json').write_text(json.dumps({'version':model_hash,'models':exports},indent=2))
    (out/'predictions.json').write_text(json.dumps(predictions))
    (out/'paper_trading.json').write_text(json.dumps(paper_results,indent=2,allow_nan=False))
    protocol={'dataset_sha256':manifest['manifest_sha256'],'train_end_exclusive':train_day,'validation_end_exclusive':test_day,
              'split':'chronological whole UTC days 60/20/20; target horizon purged at both boundaries',
              'available_days':len(days),'feature_warmup_minutes':WARMUP_US//60_000000,
              'burst_baseline':'cumulative causal baseline from the start of the data (finstream.burst); baseline_not_ready below the minimum history',
              'features_clock':'GDELT file timestamp + 15 minutes availability; closed bars at or before decision',
              'normalization':'StandardScaler fit on train only; alpha selected on validation; test never fit',
              'models_hash':model_hash,'causality':'association only; no causal impact claim'}
    (out/'protocol.json').write_text(json.dumps(protocol,indent=2))
    return records


def con_bars(out):
    con=connection()
    frame=con.execute(f'SELECT * FROM read_parquet({sqlstr(out/"bars.parquet")})').fetchdf()
    con.close()
    return frame


def research(root='data',out='artifacts/research'):
    out=Path(out);out.mkdir(parents=True,exist_ok=True)
    manifest=build_features(root,out)
    metrics=evaluate(root,out,manifest)
    print(json.dumps({'output':str(out),'metric_rows':len(metrics),'days':len(manifest['days'])}),flush=True)
    return metrics
