package io.finstream;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.*;
import org.apache.flink.api.common.state.*;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

/** Availability-time features and frozen Ridge inference; future labels are emitted separately. */
public class OnlineFeatures extends KeyedProcessFunction<String,Job.R,String> {
  public static class NewsDoc implements java.io.Serializable {
    public long available; public String id; public double tone; public boolean toneValid,direct,indirect;
    public NewsDoc(){}
  }
  public static class NewsPane implements java.io.Serializable {
    public long n,direct,indirect,toneCount; public double toneSum;
    public NewsPane(){}
  }
  public static class Decision implements java.io.Serializable {
    public long t;public double price;public String modelVersion;
    public Decision(){}
  }
  private final long cutoff,modelCutoff,historyStart;
  private final String modelJson;
  private transient MapState<Long,Job.Bar> bars;
  private transient MapState<String,NewsDoc> documents;
  private transient MapState<Long,NewsPane> panes;
  private transient MapState<Long,Decision> decisions;
  private transient JsonNode models;
  private transient String version;
  private final Job.BarAgg aggregate=new Job.BarAgg();
  public OnlineFeatures(long cutoff,String modelJson,long modelCutoff,long historyStart){this.cutoff=cutoff;this.modelJson=modelJson;this.modelCutoff=modelCutoff;this.historyStart=historyStart;}
  @Override public void open(Configuration c) throws Exception {
    bars=getRuntimeContext().getMapState(new MapStateDescriptor<>("feature-minute-bars",Long.class,Job.Bar.class));
    documents=getRuntimeContext().getMapState(new MapStateDescriptor<>("first-seen-documents",String.class,NewsDoc.class));
    panes=getRuntimeContext().getMapState(new MapStateDescriptor<>("feature-news-panes",Long.class,NewsPane.class));
    decisions=getRuntimeContext().getMapState(new MapStateDescriptor<>("pending-decisions",Long.class,Decision.class));
    JsonNode artifact=Job.JSON.readTree(modelJson);models=artifact.path("models");version=artifact.path("version").asText("untrained");
  }
  private void change(NewsDoc d,int sign) throws Exception {
    long key=((d.available-1)/900_000000L+1)*900_000000L;
    NewsPane pane=panes.get(key);if(pane==null)pane=new NewsPane();
    pane.n+=sign;if(d.direct)pane.direct+=sign;if(d.indirect)pane.indirect+=sign;
    if(d.toneValid){pane.toneCount+=sign;pane.toneSum+=sign*d.tone;}panes.put(key,pane);
  }
  @Override public void processElement(Job.R r,Context c,Collector<String> out) throws Exception {
    if(r.kind.equals("bar")) {
      // Closed 1-minute bar from the market-bars operator, keyed by its exclusive minute end.
      Job.Bar b=new Job.Bar();b.symbol=r.symbol;b.close=r.price;b.volume=r.qty;b.n=r.trade_id;b.producer=r.producer_ms;
      bars.put(r.event_us,b);
    } else if(r.kind.equals("trades")) {
      long minute=(r.event_us/60_000000L+1)*60_000000L;
      Job.Bar b=bars.get(minute);if(b==null)b=new Job.Bar();bars.put(minute,aggregate.add(r,b));
    } else if(r.kind.equals("gkg")) {
      NewsDoc old=documents.get(r.document);
      if(old==null||r.available_us<old.available||(r.available_us==old.available&&r.id.compareTo(old.id)<0)){
        if(old!=null)change(old,-1);
        NewsDoc d=new NewsDoc();d.id=r.id;d.available=r.available_us;d.toneValid=r.tone!=null;d.tone=d.toneValid?r.tone:0.;
        String text=(r.entities+";"+r.themes+";"+r.document).toLowerCase(java.util.Locale.ROOT),symbol=c.getCurrentKey();
        d.direct=symbol.equals("BTCUSDT")?text.matches("(?s).*bitcoin.*")||text.matches("(?s).*(^|[^a-z])btc([^a-z]|$).*"):
          symbol.equals("ETHUSDT")?text.contains("ethereum")||text.matches("(?s).*(^|[^a-z])eth([^a-z]|$).*"):text.contains("solana");
        d.indirect=r.themes.toLowerCase(java.util.Locale.ROOT).matches("(?s).*(crypto|monetary|interest_rate|central_bank).*");
        documents.put(r.document,d);change(d,1);
      }
    }
    long decision=((r.available_us+900_000000L-1)/900_000000L)*900_000000L;
    if(decision<=cutoff)c.timerService().registerEventTimeTimer(decision/1000);
  }
  private Double predict(Map<String,Double> f,String target,long t) {
    if(t<modelCutoff||t-historyStart<86400_000000L||!models.isArray())return null;
    for(JsonNode m:models)if(m.path("model").asText().equals("M3")&&m.path("horizon").asInt()==15&&m.path("target").asText().equals(target)){
      double p=m.path("intercept").asDouble();int i=0;
      for(JsonNode key:m.path("features")){
        Double value=f.get(key.asText());if(value==null||!Double.isFinite(value))return null;
        p+=m.path("coef").get(i).asDouble()*(value-m.path("mean").get(i).asDouble())/m.path("scale").get(i).asDouble();i++;
      }return p;
    }return null;
  }
  private double threshold() {
    if(models.isArray())for(JsonNode m:models)if(m.path("model").asText().equals("M3")&&m.path("horizon").asInt()==15&&m.path("target").asText().equals("target_return"))return m.path("signal_threshold").asDouble(0.0024);
    return 0.0024;
  }
  private Map<String,Double> features(long t) throws Exception {
    Map<String,Double> f=new LinkedHashMap<>();double n15=0,n60=0,n1440=0,tone=0,toneN=0,direct=0,indirect=0;
    for(Map.Entry<Long,NewsPane> e:panes.entries())if(e.getKey()<=t&&e.getKey()>t-86400_000000L){
      NewsPane n=e.getValue();n1440+=n.n;if(e.getKey()>t-3600_000000L){n60+=n.n;tone+=n.toneSum;toneN+=n.toneCount;direct+=n.direct;indirect+=n.indirect;}
      if(e.getKey()>t-900_000000L)n15+=n.n;
    }
    f.put("news_15",n15);f.put("news_60",n60);f.put("news_1440",n1440);f.put("tone_60",toneN==0?0:tone/toneN);f.put("direct_60",direct);f.put("indirect_60",indirect);
    Job.Bar last=bars.get(t),before15=bars.get(t-900_000000L),before60=bars.get(t-3600_000000L);
    f.put("return_15",last==null||before15==null?null:Math.log(last.close/before15.close));
    f.put("return_60",last==null||before60==null?null:Math.log(last.close/before60.close));
    double square=0,volume=0,count=0;int covered=0;
    for(long minute=t-3540_000000L;minute<=t;minute+=60_000000L){
      Job.Bar b=bars.get(minute),previous=bars.get(minute-60_000000L);if(b!=null){volume+=b.volume;count+=b.n;covered++;}
      if(b!=null&&previous!=null){double r=Math.log(b.close/previous.close);square+=r*r;}
    }
    f.put("volatility_60",covered==60?Math.sqrt(square):null);f.put("volume_60",volume);f.put("trade_count_60",count);
    return f;
  }
  @Override public void onTimer(long timestamp,OnTimerContext c,Collector<String> out) throws Exception {
    long t=timestamp*1000;if(t>cutoff)return;
    // Outcomes can be ready on a non-decision timer as well.
    for(int h:new int[]{15,60,1440}){
      long base=t-h*60_000000L;Decision d=decisions.get(base);if(d==null)continue;
      Job.Bar end=bars.get(t);Map<String,Object> label=new LinkedHashMap<>();label.put("kind","outcome");label.put("symbol",c.getCurrentKey());label.put("decision_us",base);label.put("outcome_us",t);label.put("horizon_minutes",h);label.put("model_version",d.modelVersion);
      double sq=0;int covered=0;for(long m=base+60_000000L;m<=t;m+=60_000000L){Job.Bar b=bars.get(m),prev=bars.get(m-60_000000L);if(b!=null&&prev!=null){double r=Math.log(b.close/prev.close);sq+=r*r;covered++;}}
      label.put("return",end==null?null:Math.log(end.close/d.price));label.put("realized_volatility",covered==h?Math.sqrt(sq):null);label.put("missing",end==null||covered!=h);out.collect(Job.JSON.writeValueAsString(label));
    }
    if(t%900_000000L!=0)return;
    if(t+900_000000L<=cutoff)c.timerService().registerEventTimeTimer((t+900_000000L)/1000);
    Map<String,Double> f=features(t);Double prediction=predict(f,"target_return",t),vol=predict(f,"target_volatility",t);
    Map<String,Object> signal=new LinkedHashMap<>();signal.put("kind","signal");signal.put("symbol",c.getCurrentKey());signal.put("decision_us",t);signal.put("features",f);signal.put("model_version",version);signal.put("prediction",prediction);signal.put("predicted_volatility",vol);signal.put("position",prediction!=null&&prediction>threshold()?"Long":"Flat");signal.put("feature_warmup_ready",t-historyStart>=86400_000000L);signal.put("status",t-historyStart<86400_000000L?"feature_warmup":t<modelCutoff?"model_not_available_at_decision":prediction==null?"untrained_or_missing_features":"predicted");signal.put("emit_ms",System.currentTimeMillis());out.collect(Job.JSON.writeValueAsString(signal));
    Job.Bar price=bars.get(t);if(price!=null){Decision d=new Decision();d.t=t;d.price=price.close;d.modelVersion=version;decisions.put(t,d);for(int h:new int[]{15,60,1440})if(t+h*60_000000L<=cutoff)c.timerService().registerEventTimeTimer((t+h*60_000000L)/1000);}
    List<Long> remove=new ArrayList<>();for(Long key:bars.keys())if(key<t-26*3600_000000L)remove.add(key);for(Long key:remove)bars.remove(key);
    remove.clear();for(Long key:decisions.keys())if(key<t-25*3600_000000L)remove.add(key);for(Long key:remove)decisions.remove(key);
  }
}
