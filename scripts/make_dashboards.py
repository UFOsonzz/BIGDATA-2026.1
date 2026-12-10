"""Generate the Grafana dashboards. News/market panels are anchored to the latest window of the selected run
database (variable `span` = hours back from it), so they do not depend on the dataset's calendar dates."""
import json
from pathlib import Path

RECENT = 'window_end>=(SELECT max(window_end) FROM ${db}.outputs)-${span}*3600000000'


def panel(title, sql, index, kind='table'):
    if ' WHERE ' in sql:
        sql = sql.replace(' WHERE ', ' WHERE '+RECENT+' AND ', 1)
    return {'id':index,'title':title,'type':kind,'gridPos':{'x':(index-1)%2*12,'y':(index-1)//2*9,'w':12,'h':9},
            'datasource':{'type':'grafana-clickhouse-datasource','uid':'clickhouse'},
            'targets':[{'refId':'A','rawSql':sql,'queryType':'sql','format':1,'editorType':'sql'}],
            'options':{'showHeader':True}}


def prom(title, expr, index, legend=''):
    return {'id':index,'title':title,'type':'timeseries','gridPos':{'x':(index-1)%2*12,'y':(index-1)//2*8,'w':12,'h':8},
            'datasource':{'type':'prometheus','uid':'prometheus'},'targets':[{'refId':'A','expr':expr,'legendFormat':legend}]}


base = {'schemaVersion':40,'version':2,'timezone':'utc','refresh':'10s','time':{'from':'now-6h','to':'now'},
        'templating':{'list':[{'name':'db','label':'Run database','type':'query',
                               'datasource':{'uid':'clickhouse','type':'grafana-clickhouse-datasource'},
                               'query':"SELECT name FROM system.databases WHERE startsWith(name,'bench_')",'refresh':1},
                              {'name':'window','type':'custom','query':'15,60,1440','current':{'text':'15','value':'15'}},
                              {'name':'span','label':'Hours before latest window','type':'custom','query':'6,24,72,168,1000000',
                               'current':{'text':'24','value':'24'}}]}}


def chart(title, sql, index, grid, kind, description='', **extra):
    """A panel over the whole run (no `span` filter): time series, bar charts and maps for the live demo."""
    return {'id':index,'title':title,'type':kind,'gridPos':grid,'description':description,
            'datasource':{'type':'grafana-clickhouse-datasource','uid':'clickhouse'},
            'targets':[{'refId':'A','rawSql':sql,'queryType':'sql','format':1,'editorType':'sql'}],**extra}


def grid(x, y, w, h):
    return {'x':x,'y':y,'w':w,'h':h}


def shifted(panel, dy):
    return {**panel,'gridPos':{**panel['gridPos'],'y':panel['gridPos']['y']+dy}}


def dashed(name, color):
    return {'matcher':{'id':'byName','options':name},'properties':[{'id':'color','value':{'mode':'fixed','fixedColor':color}},
            {'id':'custom.lineStyle','value':{'fill':'dash','dash':[8,6]}},{'id':'custom.lineWidth','value':1}]}


def colored(name, color, width=2):
    return {'matcher':{'id':'byName','options':name},'properties':[{'id':'color','value':{'mode':'fixed','fixedColor':color}},
            {'id':'custom.lineWidth','value':width}]}


# Time series panels follow the dashboard time range; the demo replays 08/06 00:00 -> 09/06 06:00 (configs/demo.yaml).
DEMO_TIME = {'from':'2025-06-08T00:00:00.000Z','to':'2025-06-09T06:00:00.000Z'}


def make(uid, title, panels, **extra):
    Path('deploy/grafana/dashboards/'+uid+'.json').write_text(json.dumps({**base,'uid':uid,'title':title,'panels':panels,**extra},indent=2))


LIVE_EMERGING = """WITH ${window} AS L,
 (SELECT min(window_end) FROM ${db}.outputs WHERE metric='articles' AND window_minutes=15)-900000000 AS start_us,
 (SELECT max(window_end) FROM ${db}.outputs FINAL WHERE metric='articles' AND window_minutes=${window}) AS t_star,
 (SELECT argMax(count,window_end) FROM ${db}.outputs FINAL WHERE metric='articles' AND window_minutes=${window}) AS total,
 start_us+L*60000000 AS first_end,
 intDiv(t_star-first_end,900000000) AS n
SELECT fromUnixTimestamp64Micro(t_star) window_end,c.dimension topic,c.count articles,c.sources sources,n history_windows,
 round(c.count/greatest(total,1),5) share,round(h.s1/n,5) historical_mean,
 round((c.count/greatest(total,1)-h.s1/n)/(sqrt(greatest(h.s2/n-pow(h.s1/n,2),0))+1e-6),2) score,
 round((c.count/greatest(total,1))/(h.s1/n+1e-6),1) lift
FROM (SELECT dimension,count,sources FROM ${db}.outputs FINAL WHERE metric='theme' AND window_minutes=${window}
      AND window_end=t_star AND count>=10 AND sources>=3) c
LEFT JOIN (SELECT o.dimension dimension,sum(o.count/a.count) s1,sum(pow(o.count/a.count,2)) s2
  FROM (SELECT dimension,window_end,count FROM ${db}.outputs FINAL WHERE metric='theme' AND window_minutes=${window}
        AND window_end>=first_end AND window_end<t_star) o
  INNER JOIN (SELECT window_end,count FROM ${db}.outputs FINAL WHERE metric='articles' AND window_minutes=${window}
        AND window_end>=first_end AND window_end<t_star) a ON o.window_end=a.window_end
  GROUP BY o.dimension) h ON h.dimension=c.dimension
WHERE n>=8
ORDER BY score DESC,topic ASC LIMIT 10"""


ARTICLES_15 = "SELECT fromUnixTimestamp64Micro(window_end) time,count articles FROM ${db}.outputs FINAL WHERE metric='articles' AND window_minutes=15 ORDER BY time"
GEO_LATEST = """SELECT toFloat64(splitByChar(',',dimension)[1])+2.5 lat,toFloat64(splitByChar(',',dimension)[2])+2.5 lon,count
FROM ${db}.outputs FINAL WHERE metric='geo' AND window_minutes=${window} AND dimension!='MISSING'
  AND window_end=(SELECT max(window_end) FROM ${db}.outputs WHERE metric='geo' AND window_minutes=${window})"""
GEOMAP = {'view':{'id':'coords','lat':25,'lon':10,'zoom':1.4},'controls':{'showZoom':False,'mouseWheelZoom':False},
          # Esri's public dark basemap: the default Carto basemap now asks for an API key.
          'basemap':{'type':'xyz','name':'Basemap','config':{'attribution':'Esri, HERE, Garmin, OpenStreetMap contributors',
                     'url':'https://services.arcgisonline.com/ArcGIS/rest/services/Canvas/World_Dark_Gray_Base/MapServer/tile/{z}/{y}/{x}'}},
          'layers':[{'type':'markers','name':'Events','location':{'mode':'coords','latitude':'lat','longitude':'lon'},
                     'config':{'style':{'size':{'field':'count','min':3,'max':20,'fixed':5},
                                        'color':{'field':'count','fixed':'#f47230'},'opacity':0.6,
                                        'symbol':{'mode':'fixed','fixed':'img/icons/marker/circle.svg'}},
                               'showLegend':True},'tooltip':True}]}
GLOBAL_CHARTS = [
    chart('Articles per 15 minutes', ARTICLES_15, 9, grid(0,0,12,8), 'timeseries',
          'GKG articles available in each 15-minute window, written by Flink as windows close.',
          fieldConfig={'defaults':{'custom':{'drawStyle':'bars','fillOpacity':70,'lineWidth':0},'color':{'mode':'fixed','fixedColor':'#257de0'}},'overrides':[]}),
    chart('Emerging topics now: burst score', "SELECT topic,score FROM ("+LIVE_EMERGING+")", 10, grid(12,0,12,8), 'barchart',
          'Top 10 themes of the latest closed window by burst score (same ranking as the table below).',
          options={'orientation':'horizontal','xField':'topic','showValue':'auto','legend':{'showLegend':False},'barWidth':0.7},
          fieldConfig={'defaults':{'color':{'mode':'fixed','fixedColor':'#f47230'}},'overrides':[]}),
    chart('Where events happen (latest window, 5° cells)', GEO_LATEST, 11, grid(0,8,12,10), 'geomap',
          'GDELT event locations in the latest closed window; circle size and colour = number of events.',
          options=GEOMAP, fieldConfig={'defaults':{'color':{'mode':'continuous-YlRd'}},'overrides':[]})]
GLOBAL_TABLES = [shifted(p,18) for p in [
    panel('Country/event count',"SELECT fromUnixTimestamp64Micro(window_end) time,dimension country,count FROM ${db}.outputs FINAL WHERE metric='country' AND window_minutes=${window} ORDER BY time,country",1),
    panel('CAMEO category distribution',"SELECT dimension category,sum(count) count FROM ${db}.outputs FINAL WHERE metric='category' AND window_minutes=${window} GROUP BY category ORDER BY count DESC",2),
    panel('Themes and source coverage',"SELECT fromUnixTimestamp64Micro(window_end) time,dimension theme,count,sources FROM ${db}.outputs FINAL WHERE metric='theme' AND window_minutes=${window} ORDER BY time DESC,count DESC LIMIT 100",3),
    panel('Entities and actors',"SELECT metric,dimension,count,sources,fromUnixTimestamp64Micro(window_end) time FROM ${db}.outputs FINAL WHERE metric IN ('entity','actor') AND window_minutes=${window} ORDER BY time DESC,count DESC LIMIT 100",4),
    panel('Media attention',"SELECT metric,dimension event_id,count,sources,fromUnixTimestamp64Micro(window_end) time FROM ${db}.outputs FINAL WHERE metric IN ('media','media_article') AND window_minutes=${window} ORDER BY time DESC,count DESC LIMIT 100",5),
    panel('Geographical concentration (5° cells)',"SELECT dimension cell,count,fromUnixTimestamp64Micro(window_end) time FROM ${db}.outputs FINAL WHERE metric='geo' AND window_minutes=${window} ORDER BY time DESC,count DESC LIMIT 100",6),
    {**panel('Topic bursts (Gold, cumulative baseline)',"SELECT fromUnixTimestamp64Micro(window_end) time,topic,count,sources,round(share,5) share,history_windows,round(score,2) score,round(lift,2) lift FROM ${db}.topic_bursts FINAL WHERE window_minutes=${window} AND ranked ORDER BY time DESC,score DESC LIMIT 100",7),
     'description':'Built by `finstream gold RUN_ID`. Baseline = every complete prior window since the replay start; rows below the minimum history are not ranked.'},
    {**panel('Emerging topics now (live, cumulative baseline)','SELECT 1',8),
     'targets':[{'refId':'A','rawSql':LIVE_EMERGING,'queryType':'sql','format':1,'editorType':'sql'}],
     'description':'Same ranking as top_emerging_topics, computed from the streaming results already in ClickHouse: latest closed window vs every complete prior window of the same length since the replay start. Updates while the replay runs.'}]]
# The live emerging-topics table sits next to the map, so the whole "what is breaking now" view fits one screen.
GLOBAL_TABLES = [{**p,'gridPos':grid(12,8,12,10)} if p['id']==8 else p for p in GLOBAL_TABLES]
make('global','Global News',GLOBAL_CHARTS+GLOBAL_TABLES,time=DEMO_TIME)
make('market','Market Intelligence',[panel('OHLCV',"SELECT dimension symbol,fromUnixTimestamp64Micro(window_end) time,open,high,low,close,volume,buy_volume,sell_volume FROM ${db}.outputs FINAL WHERE metric='market' ORDER BY time DESC LIMIT 300",1)])
SIGNALS = """SELECT fromUnixTimestamp64Micro(s.decision_us) decision,s.symbol,
 JSONExtractFloat(s.payload,'features','direct_60') direct_news_60,
 JSONExtractFloat(s.payload,'features','news_60') all_news_60,
 round(JSONExtractFloat(s.payload,'features','tone_60'),2) tone_60,
 round(100*JSONExtractFloat(s.payload,'features','return_15'),3) past_15m_pct,
 round(100*JSONExtract(s.payload,'prediction','Nullable(Float64)'),3) predicted_next_15m_pct,
 round(100*o.r,3) realized_next_15m_pct,
 JSONExtractString(s.payload,'position') position,
 JSONExtractString(s.payload,'status') status
FROM (SELECT symbol,decision_us,payload FROM ${db}.research FINAL WHERE kind='signal') s
LEFT JOIN (SELECT symbol,decision_us,JSONExtractFloat(payload,'return') r FROM ${db}.research FINAL
           WHERE kind='outcome' AND horizon_minutes=15) o ON s.symbol=o.symbol AND s.decision_us=o.decision_us
ORDER BY s.decision_us DESC,s.symbol LIMIT 60 SETTINGS join_use_nulls=1"""
SIGNAL_STATUS = """SELECT symbol,JSONExtractString(payload,'status') status,JSONExtractString(payload,'position') position,
 count() decisions,fromUnixTimestamp64Micro(max(decision_us)) latest
FROM ${db}.research FINAL WHERE kind='signal' GROUP BY symbol,status,position ORDER BY symbol,status,position"""


def sql_panel(title, sql, index, grid, description):
    return {**panel(title, 'SELECT 1', index), 'gridPos':grid, 'description':description,
            'targets':[{'refId':'A','rawSql':sql,'queryType':'sql','format':1,'editorType':'sql'}]}


PRICE_INDEX = """WITH (SELECT argMin(close,window_end) FROM ${db}.outputs FINAL WHERE metric='market' AND dimension='BTCUSDT') AS b0,
 (SELECT argMin(close,window_end) FROM ${db}.outputs FINAL WHERE metric='market' AND dimension='ETHUSDT') AS e0,
 (SELECT argMin(close,window_end) FROM ${db}.outputs FINAL WHERE metric='market' AND dimension='SOLUSDT') AS s0
SELECT fromUnixTimestamp64Micro(window_end) time,100*nullIf(maxIf(close,dimension='BTCUSDT'),0)/b0 BTC,
 100*nullIf(maxIf(close,dimension='ETHUSDT'),0)/e0 ETH,100*nullIf(maxIf(close,dimension='SOLUSDT'),0)/s0 SOL
FROM ${db}.outputs FINAL WHERE metric='market' GROUP BY window_end ORDER BY window_end"""
COIN_NEWS = """SELECT fromUnixTimestamp64Micro(decision_us) time,
 maxIf(JSONExtractFloat(payload,'features','direct_60'),symbol='BTCUSDT') BTC,
 maxIf(JSONExtractFloat(payload,'features','direct_60'),symbol='ETHUSDT') ETH,
 maxIf(JSONExtractFloat(payload,'features','direct_60'),symbol='SOLUSDT') SOL
FROM ${db}.research FINAL WHERE kind='signal' GROUP BY decision_us ORDER BY decision_us"""
FORECAST = """SELECT fromUnixTimestamp64Micro(s.decision_us) time,100*o.r realized,
 100*JSONExtract(s.payload,'prediction','Nullable(Float64)') predicted,0.24 threshold,-0.24 threshold_short
FROM (SELECT decision_us,payload FROM ${db}.research FINAL WHERE kind='signal' AND symbol='${symbol}'
      AND JSONExtractString(payload,'status')='predicted') s
LEFT JOIN (SELECT decision_us,JSONExtractFloat(payload,'return') r FROM ${db}.research FINAL
           WHERE kind='outcome' AND horizon_minutes=15 AND symbol='${symbol}') o ON s.decision_us=o.decision_us
ORDER BY time SETTINGS join_use_nulls=1"""
QUANT_CHARTS = [
    chart('Price index (first bar = 100)', PRICE_INDEX, 4, grid(0,0,12,8), 'timeseries',
          'Closing price of the 1-minute bars computed by Flink, rebased to 100 at the first bar so the three coins share one axis.',
          fieldConfig={'defaults':{'custom':{'lineWidth':2}},'overrides':[colored('BTC','#f2a600'),colored('ETH','#257de0'),colored('SOL','#00b894')]}),
    chart('Articles mentioning each coin (previous 60 minutes)', COIN_NEWS, 5, grid(12,0,12,8), 'timeseries',
          'News feature of each decision: GKG articles that name the coin directly, available in the 60 minutes before the decision.',
          fieldConfig={'defaults':{'custom':{'drawStyle':'bars','fillOpacity':80,'lineWidth':0,'stacking':{'mode':'normal','group':'A'}}},
                       'overrides':[colored('BTC','#f2a600',0),colored('ETH','#257de0',0),colored('SOL','#00b894',0)]}),
    chart('${symbol}: forecast vs realized 15-minute return (%)', FORECAST, 6, grid(0,8,24,9), 'timeseries',
          'Out-of-sample decisions: the model M3 forecast made at each decision and the return realized over the next '
          '15 minutes (filled in once those trades are replayed). A position opens only above the cost threshold.',
          fieldConfig={'defaults':{'custom':{'lineWidth':2,'showPoints':'always','pointSize':5},'unit':'percent'},
                       'overrides':[colored('predicted','#00b894',3),colored('realized','#9a9a9a',1),
                                    dashed('threshold','#ec4647'),dashed('threshold_short','#ec4647')]})]
SYMBOL = {'name':'symbol','label':'Coin','type':'custom','query':'BTCUSDT,ETHUSDT,SOLUSDT','current':{'text':'BTCUSDT','value':'BTCUSDT'}}
make('quant','Quant Research',QUANT_CHARTS+[shifted(p,17) for p in [
    sql_panel('Online signals (latest decisions)', SIGNALS, 1, {'x':0,'y':0,'w':24,'h':14},
              'One decision per symbol every 15 minutes of data time: features computed in Flink from news already '
              'available and closed market bars, the frozen model\'s 15-minute return forecast, and the position '
              '(Long only when the forecast clears the cost threshold). The realized 15-minute return fills in once '
              'the next 15 minutes of trades have been replayed. Run with live_research: true to see rows during the replay.'),
    sql_panel('Decisions by status', SIGNAL_STATUS, 2, {'x':0,'y':14,'w':12,'h':8},
              'feature_warmup: less than 24 h of history; model_not_available_at_decision: before the model was frozen; '
              'predicted: out-of-sample forecast.'),
    {'id':3,'type':'text','title':'Availability-safe quantitative experiments','gridPos':{'x':12,'y':14,'w':12,'h':8},
     'options':{'mode':'markdown','content':'Research artifacts: [API](http://localhost:8000/api/research/model_metrics), [protocol](http://localhost:8000/api/research/protocol). M0/M1/M2/M3, chronological purged splits, costs and limitations are exported with every research run. Association only; no trading alpha claim.'}}]],
     time={'from':'2025-06-08T22:00:00.000Z','to':DEMO_TIME['to']}, templating={'list':base['templating']['list']+[SYMBOL]})
HASHED = ("Exact distinct counts over 64-bit key hashes (collision probability ~4e-4 at 1e8 keys), spilling GROUP BY to disk: "
          "plain uniqExact over 123M tuples in three concurrent panels exceeded ClickHouse's memory limit.")
SPILL = ' SETTINGS max_bytes_before_external_group_by=2000000000, max_threads=4'
make('benchmark','Benchmark Summary',[
    {**panel('Logical output counts',"SELECT metric,window_minutes,uniqExact(cityHash64(dimension,window_end)) logical_keys FROM ${db}.outputs GROUP BY metric,window_minutes ORDER BY metric,window_minutes"+SPILL,1),'description':HASHED},
    {**panel('Physical rows and revisions',"SELECT metric,count() physical_rows,uniqExact(cityHash64(dimension,window_minutes,window_end)) logical_keys FROM ${db}.outputs GROUP BY metric"+SPILL,2),'description':HASHED},
    {**panel('Sink redelivery (offsets inserted more than once)',"SELECT attempt,count() offset_inserts,uniqExact(cityHash64(partition,offset)) distinct_offsets FROM ${db}.attempts GROUP BY attempt ORDER BY attempt"+SPILL,3),'description':HASHED}],
     refresh='')
make('system','System Monitoring',[
    prom('Records in per second (per TaskManager)','sum by (tm_id) (rate(flink_taskmanager_job_task_operator_numRecordsIn{operator_name=~".*[Ss]ource.*"}[1m]))',1,'{{tm_id}}'),
    prom('Kafka source backlog (pendingRecords)','sum(flink_taskmanager_job_task_operator_pendingRecords)',2,'pending'),
    prom('Kafka consumer-group lag','sum by (consumergroup) (kafka_consumergroup_lag)',3,'{{consumergroup}}'),
    prom('Backpressured time (ms/s, max per vertex)','max by (task_name) (flink_taskmanager_job_task_backPressuredTimeMsPerSecond)',4,'{{task_name}}'),
    prom('Busy time (ms/s, max per vertex)','max by (task_name) (flink_taskmanager_job_task_busyTimeMsPerSecond)',5,'{{task_name}}'),
    prom('Checkpoint duration / size','flink_jobmanager_job_lastCheckpointDuration',6,'duration ms'),
    prom('Job restarts','flink_jobmanager_job_numRestarts',7,'restarts'),
    prom('TaskManager CPU load','flink_taskmanager_Status_JVM_CPU_Load',8,'{{pod}}'),
    prom('TaskManager heap used','flink_taskmanager_Status_JVM_Memory_Heap_Used',9,'{{pod}}'),
    prom('RocksDB / managed memory used','flink_taskmanager_Status_Flink_Memory_Managed_Used',10,'{{pod}}'),
    prom('ClickHouse inserted rows/s','rate(ClickHouseProfileEvents_InsertedRows[1m])',11,'rows/s'),
    prom('Kafka topic end offsets (rate)','sum by (topic) (rate(kafka_topic_partition_current_offset[1m]))',12,'{{topic}}')],
    time={'from':'now-30m','to':'now'})
