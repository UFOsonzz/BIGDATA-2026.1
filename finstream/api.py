import datetime as dt
import json
import os
from pathlib import Path

from fastapi import FastAPI,HTTPException,Query
from fastapi.responses import HTMLResponse,Response
from prometheus_client import generate_latest,CONTENT_TYPE_LATEST

from .services import ch,namespace

app=FastAPI(title='FinStream',version='0.1.0')


def data_root():
    return Path(os.getenv('FINSTREAM_DATA','data'))


def runs_root():
    return Path(os.getenv('FINSTREAM_RESULTS','results'))


def query_json(sql):
    return json.loads(ch(sql+' SETTINGS output_format_json_quote_64bit_integers=0 FORMAT JSON'))['data']


@app.get('/health')
def health():
    return {'status':'ok'}


@app.get('/metrics')
def metrics():
    return Response(generate_latest(),media_type=CONTENT_TYPE_LATEST)


@app.get('/api/dataset')
def dataset():
    p=data_root()/'manifest.json'
    if not p.exists():
        raise HTTPException(404,'Dataset has not been downloaded')
    return {k:v for k,v in json.loads(p.read_text()).items() if k!='files'}


@app.get('/api/runs')
def runs():
    return [json.loads(p.read_text()) for p in sorted(runs_root().glob('suite_*/*/summary.json'))]


@app.get('/api/global/{run_id}')
def global_stats(run_id:str,window:int=15,metric:str='country'):
    if window not in (15,60,1440) or metric not in ('country','category','theme','entity','actor','mentions','media','media_article','geo','articles'):
        raise HTTPException(400,'Invalid dimension or window')
    db=namespace(run_id)
    rows=query_json(f"SELECT dimension,window_end,count,sources FROM {db}.outputs FINAL WHERE metric='{metric}' AND window_minutes={window} ORDER BY window_end DESC,count DESC LIMIT 500")
    hhi=None
    if metric=='country' and rows:
        latest=max(r['window_end'] for r in rows)
        # Calculate using all country keys in the latest window, without a top-K truncation.
        h=query_json(f"SELECT sum(pow(n/total,2)) hhi FROM (SELECT count n,sum(count) OVER() total FROM {db}.outputs FINAL WHERE metric='country' AND window_minutes={window} AND window_end={latest})")
        hhi=h[0]['hhi']
    return {'metric':metric,'window_minutes':window,'rows':rows,'hhi':hhi}


def top_emerging_topics(run_id,window_size,as_of,k=10,allow_partial=False):
    db=namespace(run_id)
    manifest=json.loads((data_root()/'manifest.json').read_text())
    start=int(dt.datetime.fromisoformat(manifest['start_utc']).timestamp()*1e6)
    end=int(dt.datetime.fromisoformat(manifest['end_utc_exclusive']).timestamp()*1e6)
    manifests=list(runs_root().glob(f'suite_*/{run_id}/manifest.json'))
    if manifests:
        replay=json.loads(manifests[-1].read_text())['slice']
        start=replay['start_us'];end=replay['cutoff_us']
    cutoff=min(as_of,end)
    # Prior matching windows, excluding prediction window. Empty topic observations contribute zero share.
    rows=query_json(f"""WITH latest AS (SELECT max(window_end) t FROM {db}.outputs FINAL
      WHERE metric='theme' AND window_minutes={window_size} AND window_end<={cutoff}),
      totals AS (SELECT window_end,count total FROM {db}.outputs FINAL
        WHERE metric='articles' AND window_minutes={window_size}),
      now AS (SELECT dimension,count,sources,window_end FROM {db}.outputs FINAL
        WHERE metric='theme' AND window_minutes={window_size} AND window_end=(SELECT t FROM latest)),
      history AS (SELECT o.dimension,o.window_end,o.count/t.total share
        FROM (SELECT * FROM {db}.outputs FINAL) o JOIN totals t USING(window_end)
        WHERE o.metric='theme' AND o.window_minutes={window_size})
      SELECT n.dimension topic,n.count AS count,n.sources AS sources,n.window_end AS window_end,n.count/any(cur.total) share,
        avg(coalesce(h.share,0)) historical_mean,stddevPopStable(coalesce(h.share,0)) historical_std,
        countIf(t.window_end>0) history_n,
        (share-historical_mean)/(historical_std+0.000001) score,
        share/(historical_mean+0.000001) lift
      FROM now n JOIN totals cur ON cur.window_end=n.window_end
      CROSS JOIN totals t
      LEFT JOIN history h ON h.dimension=n.dimension AND h.window_end=t.window_end
      WHERE n.count>=10 AND n.sources>=3 AND t.window_end<n.window_end
        AND t.window_end>=n.window_end-28*86400000000 AND t.window_end>={start}+{window_size}*60000000 GROUP BY n.dimension,n.count,n.sources,n.window_end
      HAVING history_n>=2 ORDER BY score DESC,topic LIMIT {k}""")
    for row in rows:
        row['baseline_28d_ready']=row['window_end']-start>=28*86400000000+window_size*60000000
        row['coverage']='full_28d' if row['baseline_28d_ready'] else 'insufficient_history'
    return [r for r in rows if allow_partial or r['baseline_28d_ready']]


@app.get('/api/top-emerging-topics/{run_id}')
def emerging(run_id:str,window_size:int=15,as_of:int=2**62,k:int=Query(10,ge=1,le=100),allow_partial:bool=False):
    if window_size not in (15,60,1440):
        raise HTTPException(400,'window_size must be 15,60,1440 minutes')
    rows=top_emerging_topics(run_id,window_size,as_of,k,allow_partial)
    return {'rows':rows,'baseline_days_required':28,'allow_partial':allow_partial,
            'time_basis':'observation windows; publication availability delay is 15m',
            'note':'Empty until sufficient historical coverage; partial baseline must be explicitly requested.'}


@app.get('/api/market/{run_id}')
def market(run_id:str,symbol:str='BTCUSDT'):
    if symbol not in ('BTCUSDT','ETHUSDT','SOLUSDT'):
        raise HTTPException(400,'Unknown symbol')
    return query_json(f"SELECT * EXCEPT(inserted_at) FROM {namespace(run_id)}.outputs FINAL WHERE metric='market' AND dimension='{symbol}' ORDER BY window_end LIMIT 5000")


@app.get('/api/online/{run_id}')
def online(run_id:str,kind:str='signal'):
    if kind not in ('signal','outcome'):
        raise HTTPException(400,'Unknown record type')
    rows=query_json(f"SELECT payload FROM {namespace(run_id)}.research FINAL WHERE kind='{kind}' ORDER BY decision_us DESC LIMIT 200")
    return [json.loads(r['payload']) for r in rows]


@app.get('/api/research/{artifact}')
def research(artifact:str):
    if artifact not in ('protocol','model_metrics','join_coverage','models','paper_trading'):
        raise HTTPException(404)
    p=Path('artifacts/research')/(artifact+'.json')
    if not p.exists():
        raise HTTPException(404,'Run finstream research first')
    return json.loads(p.read_text())


@app.get('/',response_class=HTMLResponse)
def index():
    return HTMLResponse('''<!doctype html><html lang="vi"><meta charset="utf-8"><meta name="viewport" content="width=device-width"><title>FinStream</title>
<style>body{font:16px system-ui;background:#0d1726;color:#e4edf8;max-width:1200px;margin:40px auto;padding:20px}select,button{background:#23334a;color:white;padding:10px;border:1px solid #51647c;border-radius:5px}pre{white-space:pre-wrap;max-height:500px;overflow:auto}section{background:#18263b;padding:20px;margin:18px 0;border-radius:12px}h1{color:#59ddc5}a{color:#59ddc5}td,th{padding:6px;text-align:left;border-bottom:1px solid #34435a}svg{width:100%;height:220px}small{color:#a1b3ca}</style>
<h1>FinStream</h1><p>Global news · Market intelligence · Quant research · Benchmark evidence</p><small>UTC · GDELT availability = file timestamp + 15m · Research signals only</small>
<section><h2>Dataset</h2><pre id="dataset"></pre></section>
<section><h2>Streaming runs</h2><select id="run"></select><select id="window"><option value="15">15 phút</option><option value="60">1 giờ</option><option value="1440">24 giờ</option></select><button id="refresh">Refresh</button><pre id="runs"></pre></section>
<section><h2>Global news</h2><select id="metric"><option>country</option><option>category</option><option>theme</option><option>entity</option><option>actor</option><option>mentions</option><option>media</option><option>geo</option></select><p id="hhi"></p><svg id="geography" viewBox="0 0 720 360" style="display:none;background:#243047"></svg><div id="global"></div></section>
<section><h2>Emerging topics</h2><small>28-day baseline required. This 20–30 GB slice may have insufficient history.</small><pre id="topics"></pre></section>
<section><h2>Market intelligence</h2><select id="symbol"><option>BTCUSDT</option><option>ETHUSDT</option><option>SOLUSDT</option></select><svg id="price" viewBox="0 0 1000 220"></svg><pre id="market"></pre></section>
<section><h2>Quant research</h2><pre id="quant"></pre><h3>Latest signals</h3><pre id="signals"></pre><a href="/docs">Query API</a></section><section><h2>System monitoring</h2><a href="http://localhost:3000">Grafana</a> · <a href="http://localhost:9090">Prometheus</a> · <a href="http://localhost:8081">Flink</a><p>Final output latency includes window and watermark waiting. Short bounded runs do not estimate sustained capacity.</p></section>
<script>
const el=id=>document.getElementById(id);async function get(p){const r=await fetch(p);if(!r.ok)throw Error(await r.text());return r.json()};function show(id,x){el(id).textContent=JSON.stringify(x,null,2)}
async function update(){const r=el('run').value,w=el('window').value;if(!r)return;try{const g=await get(`/api/global/${r}?window=${w}&metric=${el('metric').value}`);el('hhi').textContent=g.hhi===null?'':`HHI: ${g.hhi}`;el('global').replaceChildren();const t=document.createElement('table');for(const row of g.rows.slice(0,25)){const tr=t.insertRow();for(const x of [row.dimension,new Date(row.window_end/1000).toISOString(),row.count,row.sources])tr.insertCell().textContent=x}el('global').append(t);const map=el('geography');map.replaceChildren();map.style.display=g.metric==='geo'?'block':'none';if(g.metric==='geo'&&g.rows.length){const latest=Math.max(...g.rows.map(x=>x.window_end));for(const cell of g.rows.filter(x=>x.window_end===latest&&x.dimension!=='MISSING')){const [lat,lon]=cell.dimension.split(',').map(Number);const tile=document.createElementNS('http://www.w3.org/2000/svg','rect');for(const [k,v]of Object.entries({x:(lon+180)*2,y:(85-lat)*2,width:10,height:10,fill:`hsl(165 80% ${Math.min(85,30+15*Math.log1p(cell.count))}%)`}))tile.setAttribute(k,v);const title=document.createElementNS('http://www.w3.org/2000/svg','title');title.textContent=`${cell.dimension}: ${cell.count} events`;tile.append(title);map.append(tile)}}show('topics',await get(`/api/top-emerging-topics/${r}?window_size=${w}`));try{show('signals',(await get(`/api/online/${r}`)).slice(0,12).map(({symbol,decision_us,prediction,position,status,history_24h_ready})=>({symbol,decision_us,prediction,position,status,history_24h_ready})))}catch(e){show('signals',{status:'Pending online research output'})}const m=await get(`/api/market/${r}?symbol=${el('symbol').value}`);show('market',m.slice(-3));const ys=m.map(x=>x.close),lo=Math.min(...ys),hi=Math.max(...ys);el('price').replaceChildren();if(ys.length){const line=document.createElementNS('http://www.w3.org/2000/svg','polyline');line.setAttribute('points',ys.map((v,i)=>`${i*1000/Math.max(1,ys.length-1)},${200-180*(v-lo)/Math.max(.0001,hi-lo)}`).join(' '));line.setAttribute('stroke','#59ddc5');line.setAttribute('fill','none');line.setAttribute('stroke-width','2');el('price').append(line)}}catch(e){show('global',{error:String(e)})}}
(async()=>{show('dataset',await get('/api/dataset'));const rs=await get('/api/runs');show('runs',rs);for(const r of rs.filter(x=>x.status==='PASS'&&x.sink!=='blackhole')){const o=document.createElement('option');o.value=r.run_id;o.textContent=r.run_id;el('run').append(o)}try{show('quant',{protocol:await get('/api/research/protocol'),metrics:await get('/api/research/model_metrics')})}catch(e){show('quant',{status:'Research artifacts pending'})}await update()})();for(const id of ['refresh','metric','window','run','symbol'])el(id).addEventListener(id==='refresh'?'click':'change',update);
</script></html>''')
