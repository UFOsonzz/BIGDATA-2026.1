package io.finstream;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Duration;
import java.util.*;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.AggregateFunction;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.*;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.*;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;
import org.apache.kafka.common.TopicPartition;

/** The data plane: exact dedup, event-time global analytics and OHLCV. */
public class Job {
  static final ObjectMapper JSON = new ObjectMapper();
  public static class R implements java.io.Serializable {
    public String id="",kind="",country="UNKNOWN",category="",document="",event_id="",source="",themes="",entities="",symbol="",original_time="";
    public long event_us,available_us,trade_id,producer_ms,seq;
    public double price,qty;
    public Double tone,lat,lon;
    public boolean maker;
    public R() {}
  }
  public static class RSchema implements org.apache.flink.api.common.serialization.DeserializationSchema<R> {
    public R deserialize(byte[] bytes) throws java.io.IOException { return JSON.readValue(bytes,R.class); }
    public boolean isEndOfStream(R r) { return false; }
    public org.apache.flink.api.common.typeinfo.TypeInformation<R> getProducedType() { return org.apache.flink.api.common.typeinfo.TypeInformation.of(R.class); }
  }
  public static class Atom implements java.io.Serializable {
    public String metric,dimension,id,source;
    public long ts,producer;
    public Atom() {}
    Atom(String m,String d,String id,R r) { metric=m;dimension=d;this.id=id;source=r.source;ts=r.event_us/1000;producer=r.producer_ms; }
    String key() { return metric+"\u001f"+dimension; }
  }
  public static class Acc implements java.io.Serializable {
    public HashSet<String> ids=new HashSet<>(),sources=new HashSet<>();
    public String metric="",dimension="";
    public long producer=0;
    public Acc() {}
    void atom(Atom a) { metric=a.metric;dimension=a.dimension;ids.add(a.id);if(a.source!=null&&!a.source.isEmpty())sources.add(a.source);producer=Math.max(producer,a.producer); }
    Acc add(Acc a) { ids.addAll(a.ids);sources.addAll(a.sources);metric=a.metric;dimension=a.dimension;producer=Math.max(producer,a.producer);return this; }
  }
  public static class Out implements java.io.Serializable {
    public String metric,dimension;
    public long window_minutes,window_end,count,sources,version=1,max_producer_ms,emit_ms;
    public boolean is_final=true;
    public double open,high,low,close,volume,buy_volume,sell_volume;
    public Out() {}
  }
  public static class Dedup extends KeyedProcessFunction<String,R,R> {
    transient ValueState<Boolean> seen;
    @Override public void open(Configuration c) { seen=getRuntimeContext().getState(new ValueStateDescriptor<>("seen",Boolean.class)); }
    @Override public void processElement(R r,Context c,Collector<R> out) throws Exception {
      if(seen.value()==null) { seen.update(true);c.timerService().registerEventTimeTimer(r.event_us/1000+49*3600_000L);out.collect(r); }
      else getRuntimeContext().getMetricGroup().counter("duplicates").inc();
    }
    @Override public void onTimer(long t,OnTimerContext c,Collector<R> out) throws Exception { seen.clear(); }
  }
  static List<Atom> atoms(R r) {
    List<Atom> a=new ArrayList<>();
    if(r.kind.equals("export")) {
      a.add(new Atom("country",r.country,r.id,r));a.add(new Atom("category",r.category,r.id,r));
      String geo=r.lat==null||r.lon==null?"MISSING":String.format(java.util.Locale.ROOT,"%.1f,%.1f",Math.floor(r.lat/5)*5,Math.floor(r.lon/5)*5);
      a.add(new Atom("geo",geo,r.id,r));
      for(String s:r.entities.split(";")) if(!s.trim().isEmpty()) a.add(new Atom("actor",s.trim().toLowerCase(java.util.Locale.ROOT),r.id,r));
    } else if(r.kind.equals("mentions")) {
      a.add(new Atom("mentions","ALL",r.id,r));a.add(new Atom("media",r.event_id,r.id,r));
      a.add(new Atom("media_article",r.event_id,r.document,r));
    } else if(r.kind.equals("gkg")) {
      a.add(new Atom("articles","ALL",r.document,r));
      for(String s:r.themes.split(";")) if(!s.trim().isEmpty()) a.add(new Atom("theme",s.trim(),r.document,r));
      for(String s:r.entities.split(";")) if(!s.trim().isEmpty()) a.add(new Atom("entity",s.trim().toLowerCase(java.util.Locale.ROOT),r.document,r));
    }
    return a;
  }
  public static class NewsAgg implements AggregateFunction<Atom,Acc,Acc> {
    public Acc createAccumulator(){return new Acc();}
    public Acc add(Atom a,Acc b){b.atom(a);return b;}
    public Acc getResult(Acc a){return a;}
    public Acc merge(Acc a,Acc b){return a.add(b);}
  }
  public static class PaneAgg implements AggregateFunction<Acc,Acc,Acc> {
    public Acc createAccumulator(){return new Acc();}
    public Acc add(Acc a,Acc b){return b.add(a);}
    public Acc getResult(Acc a){return a;}
    public Acc merge(Acc a,Acc b){return a.add(b);}
  }
  public static class NewsOut extends ProcessWindowFunction<Acc,Out,String,TimeWindow> {
    long minutes,cutoff;
    NewsOut(long m,long c){minutes=m;cutoff=c;}
    public void process(String k,Context c,Iterable<Acc> v,Collector<Out> out){
      if(c.window().getEnd()*1000>cutoff)return;
      Acc a=v.iterator().next();Out o=new Out();o.metric=a.metric;o.dimension=a.dimension;
      o.window_minutes=minutes;o.window_end=c.window().getEnd()*1000;o.count=a.ids.size();o.sources=a.sources.size();o.max_producer_ms=a.producer;o.emit_ms=System.currentTimeMillis();out.collect(o);
    }
  }
  public static class Bar implements java.io.Serializable {
    public long n=0,first=Long.MAX_VALUE,last=Long.MIN_VALUE,firstId=Long.MAX_VALUE,lastId=Long.MIN_VALUE,producer=0;
    public double open,close,high=-Double.MAX_VALUE,low=Double.MAX_VALUE,volume,buy,sell;
    public String symbol;
    public Bar(){}
  }
  public static class BarAgg implements AggregateFunction<R,Bar,Bar> {
    public Bar createAccumulator(){return new Bar();}
    public Bar add(R r,Bar b){
      b.n++;b.symbol=r.symbol;b.producer=Math.max(b.producer,r.producer_ms);
      if(r.event_us<b.first||(r.event_us==b.first&&r.trade_id<b.firstId)){b.first=r.event_us;b.firstId=r.trade_id;b.open=r.price;}
      if(r.event_us>b.last||(r.event_us==b.last&&r.trade_id>b.lastId)){b.last=r.event_us;b.lastId=r.trade_id;b.close=r.price;}
      b.high=Math.max(b.high,r.price);b.low=Math.min(b.low,r.price);b.volume+=r.qty;
      if(r.maker)b.sell+=r.qty;else b.buy+=r.qty;return b;
    }
    public Bar getResult(Bar b){return b;}
    public Bar merge(Bar a,Bar b){throw new UnsupportedOperationException("Non-merging tumbling windows");}
  }
  public static class BarOut extends ProcessWindowFunction<Bar,Out,String,TimeWindow> {
    long cutoff;BarOut(long c){cutoff=c;}
    public void process(String k,Context c,Iterable<Bar> v,Collector<Out> out){
      if(c.window().getEnd()*1000>cutoff)return;
      Bar b=v.iterator().next();Out o=new Out();o.metric="market";o.dimension=k;o.window_minutes=1;o.window_end=c.window().getEnd()*1000;o.count=b.n;
      o.open=b.open;o.close=b.close;o.high=b.high;o.low=b.low;o.volume=b.volume;o.buy_volume=b.buy;o.sell_volume=b.sell;o.max_producer_ms=b.producer;o.emit_ms=System.currentTimeMillis();out.collect(o);
    }
  }
  public static void main(String[] args) throws Exception {
    Map<String,String> cfg=new HashMap<>();for(int i=0;i<args.length;i+=2)cfg.put(args[i].replace("--",""),args[i+1]);
    String broker=cfg.getOrDefault("broker","kafka:9092"),topic=cfg.get("input"),output=cfg.get("output");
    long cutoff=Long.parseLong(cfg.get("cutoff"));int parallelism=Integer.parseInt(cfg.getOrDefault("parallelism","1"));
    StreamExecutionEnvironment env=StreamExecutionEnvironment.getExecutionEnvironment();env.setParallelism(parallelism);
    env.enableCheckpointing(Long.parseLong(cfg.getOrDefault("checkpoint-ms","30000")),CheckpointingMode.EXACTLY_ONCE);
    env.getCheckpointConfig().setMinPauseBetweenCheckpoints(1000);
    env.getCheckpointConfig().setCheckpointTimeout(180000);
    Map<TopicPartition,Long> stops=new HashMap<>();String[] counts=cfg.get("counts").split(",");
    for(int p=0;p<counts.length;p++)stops.put(new TopicPartition(topic,p),Long.parseLong(counts[p]));
    KafkaSource<R> source=KafkaSource.<R>builder().setBootstrapServers(broker).setTopics(topic).setGroupId("flink_"+topic)
      .setStartingOffsets(OffsetsInitializer.earliest()).setBounded(OffsetsInitializer.offsets(stops)).setValueOnlyDeserializer(new RSchema()).build();
    DataStream<R> records=env.fromSource(source,WatermarkStrategy.<R>forBoundedOutOfOrderness(Duration.ofMinutes(20))
        .withTimestampAssigner((r,t)->r.event_us/1000).withIdleness(Duration.ofSeconds(60)),"bounded-kafka").uid("source")
      .map((R r)->r).returns(R.class).name("parse").uid("parse")
      .keyBy(r->r.kind+"|"+r.id).process(new Dedup()).name("dedup").uid("dedup");
    OutputTag<Atom> late=new OutputTag<Atom>("late-news"){};
    DataStream<Atom> news=records.filter(r->!r.kind.equals("trades"))
      .flatMap((R r,Collector<Atom> out)->{for(Atom a:atoms(r))out.collect(a);}).returns(Atom.class).name("global-atoms").uid("atoms");
    DataStream<Out> combined=null;
    boolean cascade=cfg.getOrDefault("window","naive").equals("cascading");
    DataStream<Acc> panes=null;
    if(cascade)panes=news.keyBy(Atom::key).window(TumblingEventTimeWindows.of(Time.minutes(15))).aggregate(new NewsAgg()).name("exact-panes").uid("panes");
    for(String m:cfg.getOrDefault("windows","15,60,1440").split(",")){
      int minutes=Integer.parseInt(m);DataStream<Out> branch;
      if(cascade)branch=panes.keyBy(a->a.metric+"\u001f"+a.dimension)
        .window(SlidingEventTimeWindows.of(Time.minutes(minutes),Time.minutes(15)))
        .aggregate(new PaneAgg(),new NewsOut(minutes,cutoff)).name("cascade-"+m).uid("cascade-"+m);
      else {
        SingleOutputStreamOperator<Out> window=news.keyBy(Atom::key)
          .window(SlidingEventTimeWindows.of(Time.minutes(minutes),Time.minutes(15))).sideOutputLateData(late)
          .aggregate(new NewsAgg(),new NewsOut(minutes,cutoff)).name("naive-"+m).uid("naive-"+m);
        window.getSideOutput(late).map(a->"{\"id\":\""+a.id+"\",\"event_ms\":"+a.ts+"}")
          .sinkTo(KafkaSink.<String>builder().setBootstrapServers(broker).setRecordSerializer(KafkaRecordSerializationSchema.builder().setTopic(output+"_late").setValueSerializationSchema(new SimpleStringSchema()).build()).setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE).build()).name("late-"+m).uid("late-"+m);
        branch=window;
      }
      combined=combined==null?branch:combined.union(branch);
    }
    DataStream<Out> bars=records.filter(r->r.kind.equals("trades")).keyBy(r->r.symbol)
      .window(TumblingEventTimeWindows.of(Time.minutes(1))).aggregate(new BarAgg(),new BarOut(cutoff)).name("market-bars").uid("market-bars");
    DataStream<String> serialized=combined.union(bars).map(JSON::writeValueAsString).returns(String.class);
    serialized.sinkTo(KafkaSink.<String>builder().setBootstrapServers(broker)
      .setRecordSerializer(KafkaRecordSerializationSchema.builder().setTopic(output).setValueSerializationSchema(new SimpleStringSchema()).build())
      .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE).build()).name("versioned-output").uid("output");
    DataStream<R> featureInput=records.filter(r->r.kind.equals("trades")||r.kind.equals("gkg"))
      .flatMap((R r,Collector<R> out)->{if(r.kind.equals("trades"))out.collect(r);else for(String symbol:new String[]{"BTCUSDT","ETHUSDT","SOLUSDT"}){R copy=JSON.readValue(JSON.writeValueAsString(r),R.class);copy.symbol=symbol;out.collect(copy);}}).returns(R.class);
    featureInput.keyBy(r->r.symbol).process(new OnlineFeatures(cutoff,cfg.getOrDefault("model-json","{}"),Long.parseLong(cfg.getOrDefault("model-cutoff","0")),Long.parseLong(cfg.getOrDefault("history-start","0"))))
      .name("availability-features-ridge-outcomes").uid("research-signals")
      .sinkTo(KafkaSink.<String>builder().setBootstrapServers(broker).setRecordSerializer(KafkaRecordSerializationSchema.builder().setTopic(output+"_research").setValueSerializationSchema(new SimpleStringSchema()).build()).setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE).build()).name("research-output").uid("research-output");
    env.execute("FinStream "+topic);
  }
}
