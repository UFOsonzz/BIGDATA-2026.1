import json
from pathlib import Path

def panel(title,sql,index,kind='table'):
    if ' WHERE ' in sql:
        sql=sql.replace(' WHERE ', ' WHERE window_end>=${__from}*1000 AND window_end<=${__to}*1000 AND ',1)
    return {'id':index,'title':title,'type':kind,'gridPos':{'x':(index-1)%2*12,'y':(index-1)//2*9,'w':12,'h':9},
            'datasource':{'type':'grafana-clickhouse-datasource','uid':'clickhouse'},
            'targets':[{'refId':'A','rawSql':sql,'queryType':'sql','format':1,'editorType':'sql'}],
            'options':{'showHeader':True}}

base={'schemaVersion':40,'version':1,'timezone':'utc','refresh':'10s','time':{'from':'2025-06-01T00:00:00Z','to':'2025-06-12T00:00:00Z'},
      'templating':{'list':[{'name':'db','label':'Run database','type':'query','datasource':{'uid':'clickhouse','type':'grafana-clickhouse-datasource'},
                            'query':"SELECT name FROM system.databases WHERE startsWith(name,'bench_')",'refresh':1},
                           {'name':'window','type':'custom','query':'15,60,1440','current':{'text':'15','value':'15'}}]}}
def make(uid,title,panels):
    Path('deploy/grafana/dashboards/'+uid+'.json').write_text(json.dumps({**base,'uid':uid,'title':title,'panels':panels},indent=2))
make('global','Global News',[
    panel('Country/event count',"SELECT fromUnixTimestamp64Micro(window_end) time,dimension country,count FROM ${db}.outputs FINAL WHERE metric='country' AND window_minutes=${window} ORDER BY time,country",1),
    panel('CAMEO category distribution',"SELECT dimension category,sum(count) count FROM ${db}.outputs FINAL WHERE metric='category' AND window_minutes=${window} GROUP BY category ORDER BY count DESC",2),
    panel('Themes and source coverage',"SELECT fromUnixTimestamp64Micro(window_end) time,dimension theme,count,sources FROM ${db}.outputs FINAL WHERE metric='theme' AND window_minutes=${window} ORDER BY time DESC,count DESC LIMIT 100",3),
    panel('Entities and actors',"SELECT metric,dimension,count,sources,fromUnixTimestamp64Micro(window_end) time FROM ${db}.outputs FINAL WHERE metric IN ('entity','actor') AND window_minutes=${window} ORDER BY time DESC,count DESC LIMIT 100",4),
    panel('Media attention',"SELECT metric,dimension event_id,count,sources,fromUnixTimestamp64Micro(window_end) time FROM ${db}.outputs FINAL WHERE metric IN ('media','media_article') AND window_minutes=${window} ORDER BY time DESC,count DESC LIMIT 100",5),
    panel('Geographical concentration (5° cells)',"SELECT dimension cell,count,fromUnixTimestamp64Micro(window_end) time FROM ${db}.outputs FINAL WHERE metric='geo' AND window_minutes=${window} ORDER BY time DESC,count DESC LIMIT 100",6)])
make('market','Market Intelligence',[panel('OHLCV',"SELECT dimension symbol,fromUnixTimestamp64Micro(window_end) time,open,high,low,close,volume,buy_volume,sell_volume FROM ${db}.outputs FINAL WHERE metric='market' ORDER BY time DESC LIMIT 300",1)])
make('quant','Quant Research',[{'id':1,'type':'text','title':'Availability-safe quantitative experiments','gridPos':{'x':0,'y':0,'w':24,'h':12},'options':{'mode':'markdown','content':'Research artifacts: [API](http://localhost:8000/api/research/model_metrics), [protocol](http://localhost:8000/api/research/protocol). M0/M1/M2/M3, chronological purged splits, costs and limitations are exported with every research run. A short dataset cannot establish trading alpha or a 28-day baseline.'}}])
make('benchmark','Benchmark Summary',[panel('Logical output counts',"SELECT metric,window_minutes,count() logical_keys FROM ${db}.outputs FINAL GROUP BY metric,window_minutes ORDER BY metric,window_minutes",1),panel('Physical rows and revisions',"SELECT metric,count() physical_rows,uniqExact(tuple(dimension,window_minutes,window_end)) logical_keys FROM ${db}.outputs GROUP BY metric",2)])
make('system','System Monitoring',[{'id':i,'title':title,'type':'timeseries','gridPos':{'x':0,'y':(i-1)*9,'w':24,'h':9},'datasource':{'type':'prometheus','uid':'prometheus'},'targets':[{'refId':'A','expr':expr}]} for i,(title,expr) in enumerate([
 ('Processed input rate','rate(flink_taskmanager_job_task_operator_numRecordsIn[1m])'),
 ('Backpressure time','flink_taskmanager_job_task_backPressuredTimeMsPerSecond'),
 ('Checkpoint duration','flink_jobmanager_job_lastCheckpointDuration'),
 ('JVM heap','flink_taskmanager_Status_JVM_Memory_Heap_Used')],1)])

p=Path('deploy/grafana/dashboards/system.json');d=json.loads(p.read_text());d['time']={'from':'now-30m','to':'now'};p.write_text(json.dumps(d,indent=2))
