package io.finstream;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Duration;
import java.util.*;
import org.apache.flink.api.common.accumulators.DoubleCounter;
import org.apache.flink.api.common.accumulators.LongCounter;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.AggregateFunction;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.*;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.*;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;

/** The data plane: exact dedup, event-time global analytics, OHLCV and online research features. */
public class Job {
  static final ObjectMapper JSON = new ObjectMapper().configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);
  static final String US = "\u001f";
  static final String[] SYMBOLS = {"BTCUSDT", "ETHUSDT", "SOLUSDT"};

  public static class R implements java.io.Serializable {
    public String id="",kind="",country="UNKNOWN",category="",document="",event_id="",source="",themes="",entities="",symbol="",original_time="";
    public long event_us,available_us,trade_id,producer_ms,seq,ingest_ms,kafka_offset;
    public int kafka_partition;
    public double price,qty;
    public Double tone,lat,lon;
    public boolean maker;
    public R() {}
    R copy() {
      R c=new R();
      c.id=id;c.kind=kind;c.country=country;c.category=category;c.document=document;c.event_id=event_id;c.source=source;
      c.themes=themes;c.entities=entities;c.symbol=symbol;c.original_time=original_time;c.event_us=event_us;c.available_us=available_us;
      c.trade_id=trade_id;c.producer_ms=producer_ms;c.seq=seq;c.ingest_ms=ingest_ms;c.kafka_offset=kafka_offset;c.kafka_partition=kafka_partition;
      c.price=price;c.qty=qty;c.tone=tone;c.lat=lat;c.lon=lon;c.maker=maker;
      return c;
    }
  }

  /** Reads the replay JSON and keeps the Kafka producer timestamp, partition/offset and source read time. */
  public static class RSchema implements KafkaRecordDeserializationSchema<R> {
    @Override public void deserialize(ConsumerRecord<byte[],byte[]> record,Collector<R> out) throws java.io.IOException {
      R r=JSON.readValue(record.value(),R.class);
      if(r.country==null)r.country="UNKNOWN";
      r.producer_ms=record.timestamp();
      r.ingest_ms=System.currentTimeMillis();
      r.kafka_partition=record.partition();
      r.kafka_offset=record.offset();
      out.collect(r);
    }
    @Override public TypeInformation<R> getProducedType() { return TypeInformation.of(R.class); }
  }

  public static class Atom implements java.io.Serializable {
    public String metric,dimension,id,source;
    public long ts,producer;
    public Atom() {}
    Atom(String m,String d,String id,R r) { metric=m;dimension=d;this.id=id;source=r.source;ts=r.event_us/1000;producer=r.producer_ms; }
    String key() { return metric+US+dimension; }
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
    transient org.apache.flink.metrics.Counter duplicates;
    @Override public void open(Configuration c) {
      seen=getRuntimeContext().getState(new ValueStateDescriptor<>("seen",Boolean.class));
      duplicates=getRuntimeContext().getMetricGroup().counter("duplicates");
    }
    @Override public void processElement(R r,Context c,Collector<R> out) throws Exception {
      if(seen.value()==null) { seen.update(true);c.timerService().registerEventTimeTimer(r.event_us/1000+49*3600_000L);out.collect(r); }
      else duplicates.inc();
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

  /** Parses "media=15,60;media_article=15,60". Metrics not listed use every configured window. */
  static HashMap<String,HashSet<Integer>> metricWindows(String spec) {
    HashMap<String,HashSet<Integer>> m=new HashMap<>();
    if(spec==null||spec.isBlank())return m;
    for(String part:spec.split(";")) {
      if(part.isBlank())continue;
      String[] kv=part.split("=",2);
      HashSet<Integer> sizes=new HashSet<>();
      for(String s:kv[1].split(","))if(!s.isBlank())sizes.add(Integer.parseInt(s.trim()));
      m.put(kv[0].trim(),sizes);
    }
    return m;
  }
  static boolean allowed(Map<String,HashSet<Integer>> metricWindows,String metric,int minutes) {
    HashSet<Integer> s=metricWindows.get(metric);
    return s==null||s.contains(minutes);
  }
  static int[] parseWindows(String spec) {
    return Arrays.stream(spec.split(",")).filter(s->!s.isBlank()).mapToInt(s->Integer.parseInt(s.trim())).toArray();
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
      Bar b=v.iterator().next();Out o=new Out();o.metric="market";o.dimension=b.symbol;o.window_minutes=1;o.window_end=c.window().getEnd()*1000;o.count=b.n;
      o.open=b.open;o.close=b.close;o.high=b.high;o.low=b.low;o.volume=b.volume;o.buy_volume=b.buy;o.sell_volume=b.sell;o.max_producer_ms=b.producer;o.emit_ms=System.currentTimeMillis();out.collect(o);
    }
  }

  /** A closed 1-minute bar re-expressed as a record for the online feature operator. */
  static R barRecord(Out o) {
    R r=new R();r.kind="bar";r.id=o.dimension+"|"+o.window_end;r.symbol=o.dimension;r.event_us=o.window_end;r.available_us=o.window_end;
    r.price=o.close;r.qty=o.volume;r.trade_id=o.count;r.producer_ms=o.max_producer_ms;
    return r;
  }

  /**
   * Blackhole sink: no external write. Per (metric, window) row/value digests are exposed as job accumulators so
   * the harness can compare them with the oracle without a sink in the measurement path.
   */
  public static class DigestSink extends RichSinkFunction<Out> {
    private transient Map<String,LongCounter> longs;
    private transient Map<String,DoubleCounter> doubles;
    @Override public void open(Configuration c){longs=new HashMap<>();doubles=new HashMap<>();}
    private LongCounter l(String name){return longs.computeIfAbsent(name,n->{LongCounter x=new LongCounter();getRuntimeContext().addAccumulator(n,x);return x;});}
    private DoubleCounter d(String name){return doubles.computeIfAbsent(name,n->{DoubleCounter x=new DoubleCounter();getRuntimeContext().addAccumulator(n,x);return x;});}
    @Override public void invoke(Out o,Context c){
      String p="digest|"+o.metric+"|"+o.window_minutes+"|";
      l(p+"keys").add(1);l(p+"count").add(o.count);l(p+"sources").add(o.sources);
      if(o.metric.equals("market")){d(p+"close").add(o.close);d(p+"volume").add(o.volume);d(p+"open").add(o.open);}
    }
  }

  static KafkaSink<String> kafkaSink(String broker,String topic) {
    Properties p=new Properties();
    p.setProperty("compression.type","lz4");p.setProperty("linger.ms","20");p.setProperty("batch.size","262144");
    return KafkaSink.<String>builder().setBootstrapServers(broker).setKafkaProducerConfig(p)
      .setRecordSerializer(KafkaRecordSerializationSchema.builder().setTopic(topic).setValueSerializationSchema(new SimpleStringSchema()).build())
      .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE).build();
  }

  /** News analytics for every configured window size. Mode: naive | cascading | incremental. */
  public static class NewsResult { public DataStream<Out> out; public DataStream<Atom> late; }
  public static NewsResult news(DataStream<Atom> news,String mode,int[] windows,HashMap<String,HashSet<Integer>> metricWindows,long cutoff) {
    NewsResult result=new NewsResult();
    if(mode.equals("incremental")) {
      result.out=news.flatMap(new ExactSliding.ToPresence()).returns(ExactSliding.Presence.class).name("member-presence").uid("presence")
        .keyBy(ExactSliding.Presence::key).process(new ExactSliding.PresenceFunction(windows,metricWindows)).returns(ExactSliding.Delta.class).name("interval-deltas").uid("interval-deltas")
        .keyBy(ExactSliding.Delta::key).process(new ExactSliding.WindowCounter(cutoff)).returns(Out.class).name("incremental-windows").uid("incremental-windows");
      return result;
    }
    boolean cascade=mode.equals("cascading");
    if(!cascade&&!mode.equals("naive"))throw new IllegalArgumentException("Unknown window mode "+mode);
    OutputTag<Atom> lateTag=new OutputTag<Atom>("late-news"){};
    DataStream<Acc> panes=cascade?news.keyBy(Atom::key).window(TumblingEventTimeWindows.of(Time.minutes(15))).aggregate(new NewsAgg()).name("exact-panes").uid("panes"):null;
    for(int minutes:windows){
      DataStream<Out> branch;
      if(cascade) {
        branch=panes.filter(a->allowed(metricWindows,a.metric,minutes)).keyBy(a->a.metric+US+a.dimension)
          .window(SlidingEventTimeWindows.of(Time.minutes(minutes),Time.minutes(15)))
          .aggregate(new PaneAgg(),new NewsOut(minutes,cutoff)).name("cascade-"+minutes).uid("cascade-"+minutes);
      } else {
        SingleOutputStreamOperator<Out> window=news.filter(a->allowed(metricWindows,a.metric,minutes)).keyBy(Atom::key)
          .window(SlidingEventTimeWindows.of(Time.minutes(minutes),Time.minutes(15))).sideOutputLateData(lateTag)
          .aggregate(new NewsAgg(),new NewsOut(minutes,cutoff)).name("naive-"+minutes).uid("naive-"+minutes);
        DataStream<Atom> late=window.getSideOutput(lateTag);
        result.late=result.late==null?late:result.late.union(late);
        branch=window;
      }
      result.out=result.out==null?branch:result.out.union(branch);
    }
    return result;
  }

  public static void main(String[] args) throws Exception {
    Map<String,String> cfg=new HashMap<>();for(int i=0;i+1<args.length;i+=2)cfg.put(args[i].replace("--",""),args[i+1]);
    String broker=cfg.getOrDefault("broker","kafka:9092"),topic=cfg.get("input"),output=cfg.get("output");
    String sink=cfg.getOrDefault("sink","kafka");
    long cutoff=Long.parseLong(cfg.get("cutoff"));int parallelism=Integer.parseInt(cfg.getOrDefault("parallelism","1"));
    long latencyEvery=Long.parseLong(cfg.getOrDefault("latency-every","0"));
    StreamExecutionEnvironment env=StreamExecutionEnvironment.getExecutionEnvironment();env.setParallelism(parallelism);
    env.enableCheckpointing(Long.parseLong(cfg.getOrDefault("checkpoint-ms","30000")),CheckpointingMode.EXACTLY_ONCE);
    env.getCheckpointConfig().setMinPauseBetweenCheckpoints(1000);
    env.getCheckpointConfig().setCheckpointTimeout(Long.parseLong(cfg.getOrDefault("checkpoint-timeout-ms","600000")));
    Map<TopicPartition,Long> stops=new HashMap<>();String[] counts=cfg.get("counts").split(",");
    for(int p=0;p<counts.length;p++)stops.put(new TopicPartition(topic,p),Long.parseLong(counts[p]));
    // The input topic may be a shared immutable seed; the group/client IDs are unique per run (derived from output).
    KafkaSource<R> source=KafkaSource.<R>builder().setBootstrapServers(broker).setTopics(topic).setGroupId("flink_"+output)
      .setClientIdPrefix("finstream_"+output).setStartingOffsets(OffsetsInitializer.earliest()).setBounded(OffsetsInitializer.offsets(stops))
      .setProperty("partition.discovery.interval.ms","-1").setDeserializer(new RSchema()).build();
    DataStream<R> records=env.fromSource(source,WatermarkStrategy.<R>forBoundedOutOfOrderness(Duration.ofMinutes(20))
        .withTimestampAssigner((r,t)->r.event_us/1000).withIdleness(Duration.ofSeconds(60)),"bounded-kafka").uid("source")
      .keyBy(r->r.kind+"|"+r.id).process(new Dedup()).name("dedup").uid("dedup");
    if(latencyEvery>0) {
      // Raw source-to-processed latency: Kafka producer timestamp -> Flink source read -> parsed and deduplicated.
      records.filter(r->r.seq%latencyEvery==0).map(r->"{\"seq\":"+r.seq+",\"kind\":\""+r.kind+"\",\"partition\":"+r.kafka_partition+",\"offset\":"+r.kafka_offset
          +",\"producer_ms\":"+r.producer_ms+",\"ingest_ms\":"+r.ingest_ms+",\"processed_ms\":"+System.currentTimeMillis()+",\"event_us\":"+r.event_us+"}")
        .returns(String.class).name("latency-sample").uid("latency-sample").sinkTo(kafkaSink(broker,output+"_latency")).name("latency-output").uid("latency-output");
    }
    DataStream<Atom> news=records.filter(r->!r.kind.equals("trades"))
      .flatMap((R r,Collector<Atom> out)->{for(Atom a:atoms(r))out.collect(a);}).returns(Atom.class).name("global-atoms").uid("atoms");
    NewsResult analytics=news(news,cfg.getOrDefault("window","incremental"),parseWindows(cfg.getOrDefault("windows","15,60,1440")),
      metricWindows(cfg.getOrDefault("metric-windows","")),cutoff);
    if(analytics.late!=null)
      analytics.late.map(a->"{\"id\":\""+a.id.replace("\\","\\\\").replace("\"","\\\"")+"\",\"metric\":\""+a.metric+"\",\"event_ms\":"+a.ts+"}").returns(String.class)
        .sinkTo(kafkaSink(broker,output+"_late")).name("late-output").uid("late-output");
    // Bars are keyed by (symbol, minute) so OHLCV work spreads over all subtasks rather than three symbol keys.
    DataStream<Out> bars=records.filter(r->r.kind.equals("trades")).keyBy(r->r.symbol+"|"+(r.event_us/60_000_000L))
      .window(TumblingEventTimeWindows.of(Time.minutes(1))).aggregate(new BarAgg(),new BarOut(cutoff)).name("market-bars").uid("market-bars");
    DataStream<Out> combined=analytics.out.union(bars);
    if(sink.equals("blackhole")) combined.addSink(new DigestSink()).name("blackhole-digest").uid("output");
    else combined.map(JSON::writeValueAsString).returns(String.class).name("serialize").uid("serialize")
      .sinkTo(kafkaSink(broker,output)).name("versioned-output").uid("versioned-output");
    // Online features consume closed bars plus first-seen GKG documents (per asset), not every raw trade.
    DataStream<R> featureInput=bars.map(Job::barRecord).returns(R.class).name("bar-records").uid("bar-records")
      .union(records.filter(r->r.kind.equals("gkg")).flatMap((R r,Collector<R> out)->{for(String symbol:SYMBOLS){R copy=r.copy();copy.symbol=symbol;out.collect(copy);}}).returns(R.class).name("gkg-per-asset").uid("gkg-per-asset"));
    featureInput.keyBy(r->r.symbol).process(new OnlineFeatures(cutoff,cfg.getOrDefault("model-json","{}"),Long.parseLong(cfg.getOrDefault("model-cutoff","0")),Long.parseLong(cfg.getOrDefault("history-start","0"))))
      .name("availability-features-ridge-outcomes").uid("research-signals")
      .sinkTo(kafkaSink(broker,output+"_research")).name("research-output").uid("research-output");
    env.execute("FinStream "+output);
  }
}
