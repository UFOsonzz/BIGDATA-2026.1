package io.finstream;

import java.util.*;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.PrimitiveArrayTypeInfo;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

/**
 * Exact distinct counts for sliding event-time windows (slide = 15 minutes) without per-window sets.
 *
 * <p>A member (article URL, event ID or source) observed in pane {@code i} belongs to every window whose end
 * index {@code e} satisfies {@code i + 1 <= e <= i + S}, where {@code S} is the window length in panes. Stage A
 * keeps, per (metric, dimension, member), only the panes in which that member was observed and emits the newly
 * covered end-index intervals as +1/-1 deltas. Stage B keeps, per (metric, dimension, window size), a running
 * prefix sum of those deltas and emits one final row per window end when the watermark passes it.
 *
 * <p>State is proportional to distinct members inside the largest window, instead of members multiplied by the
 * number of overlapping windows (96 for 24 hours). Results equal the naive set-based windows: windows that the
 * watermark has already finalized are not revised (late contributions are counted and dropped, like Flink's
 * window operator), and windows after the replay cutoff are suppressed.
 */
public final class ExactSliding {
  private ExactSliding() {}

  public static final long SLIDE_MS = 900_000L;
  static final String US = "\u001f";

  /** One observation of a member in a 15-minute pane. Channel 0 = distinct IDs, 1 = distinct sources. */
  public static class Presence implements java.io.Serializable {
    public String metric, dimension, member;
    public int channel;
    public long pane, producer;
    public Presence() {}
    public String key() { return metric + US + dimension + US + channel + US + member; }
  }

  /** A change of a window's distinct count starting at window-end index {@code end}. */
  public static class Delta implements java.io.Serializable {
    public String metric, dimension;
    public int minutes, channel, delta;
    public long end, producer;
    public Delta() {}
    public String key() { return metric + US + dimension + US + minutes; }
  }

  public static class ToPresence implements FlatMapFunction<Job.Atom, Presence> {
    @Override public void flatMap(Job.Atom a, Collector<Presence> out) {
      long pane = Math.floorDiv(a.ts, SLIDE_MS);
      out.collect(presence(a, 0, a.id, pane));
      if (a.source != null && !a.source.isEmpty()) out.collect(presence(a, 1, a.source, pane));
    }
    private static Presence presence(Job.Atom a, int channel, String member, long pane) {
      Presence p = new Presence();
      p.metric = a.metric; p.dimension = a.dimension; p.member = member == null ? "" : member;
      p.channel = channel; p.pane = pane; p.producer = a.producer;
      return p;
    }
  }

  /** Uncovered parts of [a,b] given existing occurrences, each covering [j+1, j+size]. occ must be sorted. */
  static List<long[]> uncovered(long a, long b, long[] occ, long size) {
    List<long[]> segments = new ArrayList<>();
    long cursor = a;
    for (long j : occ) {
      long lo = j + 1, hi = j + size;
      if (hi < cursor) continue;
      if (lo > b) break;
      if (lo > cursor) segments.add(new long[] {cursor, Math.min(lo - 1, b)});
      cursor = Math.max(cursor, hi + 1);
      if (cursor > b) break;
    }
    if (cursor <= b) segments.add(new long[] {cursor, b});
    return segments;
  }

  public static class PresenceFunction extends KeyedProcessFunction<String, Presence, Delta> {
    private final int[] windows;
    private final HashMap<String, HashSet<Integer>> metricWindows;
    private final long maxPanes;
    private transient ValueState<long[]> occurrences;
    private transient org.apache.flink.metrics.Counter late;

    public PresenceFunction(int[] windows, HashMap<String, HashSet<Integer>> metricWindows) {
      this.windows = windows.clone();
      this.metricWindows = metricWindows;
      long max = 0;
      for (int w : windows) {
        if (w <= 0 || w % 15 != 0) throw new IllegalArgumentException("Window sizes must be positive multiples of 15 minutes: " + w);
        max = Math.max(max, w / 15);
      }
      this.maxPanes = max;
    }

    @Override public void open(Configuration c) {
      occurrences = getRuntimeContext().getState(new ValueStateDescriptor<>("member-panes", PrimitiveArrayTypeInfo.LONG_PRIMITIVE_ARRAY_TYPE_INFO));
      late = getRuntimeContext().getMetricGroup().counter("lateFinalizedContributions");
    }

    @Override public void processElement(Presence p, Context ctx, Collector<Delta> out) throws Exception {
      long[] occ = occurrences.value();
      if (occ == null) occ = new long[0];
      if (Arrays.binarySearch(occ, p.pane) >= 0) return;
      long wm = ctx.timerService().currentWatermark();
      // Window end e is final once the watermark reached e*SLIDE-1; deltas are only emitted for open windows.
      long firstOpen = wm == Long.MIN_VALUE ? Long.MIN_VALUE : Math.floorDiv(wm + 1, SLIDE_MS) + 1;
      for (int minutes : windows) {
        if (!Job.allowed(metricWindows, p.metric, minutes)) continue;
        long size = minutes / 15;
        for (long[] segment : uncovered(p.pane + 1, p.pane + size, occ, size)) {
          long from = Math.max(segment[0], firstOpen);
          if (from > segment[1]) { late.inc(); continue; }
          out.collect(delta(p, minutes, from, 1));
          out.collect(delta(p, minutes, segment[1] + 1, -1));
        }
      }
      long[] next = Arrays.copyOf(occ, occ.length + 1);
      next[occ.length] = p.pane;
      Arrays.sort(next);
      occurrences.update(next);
      ctx.timerService().registerEventTimeTimer((p.pane + maxPanes + 1) * SLIDE_MS);
    }

    private static Delta delta(Presence p, int minutes, long end, int sign) {
      Delta d = new Delta();
      d.metric = p.metric; d.dimension = p.dimension; d.minutes = minutes; d.channel = p.channel;
      d.end = end; d.delta = sign; d.producer = p.producer;
      return d;
    }

    @Override public void onTimer(long t, OnTimerContext ctx, Collector<Delta> out) throws Exception {
      long[] occ = occurrences.value();
      if (occ == null) return;
      // An occurrence is irrelevant once every window that could contain it is final.
      long[] keep = Arrays.stream(occ).filter(j -> (j + maxPanes + 1) * SLIDE_MS > t).toArray();
      if (keep.length == 0) occurrences.clear(); else occurrences.update(keep);
    }
  }

  public static class WindowCounter extends KeyedProcessFunction<String, Delta, Job.Out> {
    private final long cutoffUs;
    private transient MapState<Long, long[]> pending;
    private transient ValueState<long[]> running;
    private transient org.apache.flink.metrics.Counter inconsistent;

    public WindowCounter(long cutoffUs) { this.cutoffUs = cutoffUs; }

    @Override public void open(Configuration c) {
      pending = getRuntimeContext().getMapState(new MapStateDescriptor<>("pending-deltas", Types.LONG, PrimitiveArrayTypeInfo.LONG_PRIMITIVE_ARRAY_TYPE_INFO));
      running = getRuntimeContext().getState(new ValueStateDescriptor<>("running-counts", PrimitiveArrayTypeInfo.LONG_PRIMITIVE_ARRAY_TYPE_INFO));
      inconsistent = getRuntimeContext().getMetricGroup().counter("inconsistentWindowCounts");
    }

    @Override public void processElement(Delta d, Context ctx, Collector<Job.Out> out) throws Exception {
      long[] v = pending.get(d.end);
      if (v == null) v = new long[3];
      v[d.channel] += d.delta;
      v[2] = Math.max(v[2], d.producer);
      pending.put(d.end, v);
      ctx.timerService().registerEventTimeTimer(d.end * SLIDE_MS - 1);
    }

    @Override public void onTimer(long t, OnTimerContext ctx, Collector<Job.Out> out) throws Exception {
      long e = (t + 1) / SLIDE_MS;
      long[] run = running.value();
      if (run == null) run = new long[3];
      long[] v = pending.get(e);
      if (v != null) {
        run[0] += v[0]; run[1] += v[1]; run[2] = Math.max(run[2], v[2]);
        pending.remove(e);
      }
      if (run[0] > 0) {
        long endUs = e * SLIDE_MS * 1000L;
        if (endUs <= cutoffUs) {
          String key = ctx.getCurrentKey();
          int first = key.indexOf(US), last = key.lastIndexOf(US);
          Job.Out o = new Job.Out();
          o.metric = key.substring(0, first);
          o.dimension = key.substring(first + 1, last);
          o.window_minutes = Long.parseLong(key.substring(last + 1));
          o.window_end = endUs;
          o.count = run[0];
          o.sources = run[1];
          o.max_producer_ms = run[2];
          o.emit_ms = System.currentTimeMillis();
          out.collect(o);
        }
        running.update(run);
        ctx.timerService().registerEventTimeTimer((e + 1) * SLIDE_MS - 1);
      } else {
        if (run[0] < 0 || run[1] != 0) inconsistent.inc();
        running.clear();
      }
    }
  }
}
