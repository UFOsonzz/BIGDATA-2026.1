package io.finstream;

import static org.junit.jupiter.api.Assertions.*;

import java.time.Duration;
import java.util.*;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.CloseableIterator;
import org.junit.jupiter.api.Test;

class ExactSlidingTest {
  static final long PANE = ExactSliding.SLIDE_MS;
  static final int[] WINDOWS = {15, 60, 1440};

  @Test void uncoveredSubtractsEqualLengthIntervals() {
    // Existing occurrences 10 and 14 cover [11,14] and [15,18] for size 4.
    List<long[]> parts = ExactSliding.uncovered(13, 16, new long[] {10, 14}, 4);
    assertTrue(parts.isEmpty());
    parts = ExactSliding.uncovered(21, 24, new long[] {10, 14}, 4);
    assertEquals(1, parts.size());
    assertArrayEquals(new long[] {21, 24}, parts.get(0));
    parts = ExactSliding.uncovered(12, 22, new long[] {14}, 4);
    assertEquals(2, parts.size());
    assertArrayEquals(new long[] {12, 14}, parts.get(0));
    assertArrayEquals(new long[] {19, 22}, parts.get(1));
  }

  static List<Job.Atom> randomAtoms(long seed, int n) {
    Random random = new Random(seed);
    String[] metrics = {"theme", "media", "country"};
    String[] dimensions = {"A", "B", "C", "D"};
    String[] sources = {"", "a.org", "b.org", "c.org", "d.org"};
    List<Job.Atom> atoms = new ArrayList<>();
    long clock = 3 * 24 * 3600_000L;
    for (int i = 0; i < n; i++) {
      clock += random.nextInt(120_000);
      Job.Atom a = new Job.Atom();
      a.metric = metrics[random.nextInt(metrics.length)];
      a.dimension = dimensions[random.nextInt(dimensions.length)];
      a.id = "id" + random.nextInt(60);
      a.source = sources[random.nextInt(sources.length)];
      a.ts = clock - random.nextInt(600_000); // bounded disorder below the 20-minute watermark bound
      a.producer = i;
      atoms.add(a);
    }
    return atoms;
  }

  static Map<String, long[]> bruteForce(List<Job.Atom> atoms, HashMap<String, HashSet<Integer>> metricWindows, long cutoffUs) {
    Map<String, Set<String>> ids = new HashMap<>(), sources = new HashMap<>();
    for (Job.Atom a : atoms) {
      long pane = Math.floorDiv(a.ts, PANE);
      for (int minutes : WINDOWS) {
        if (!Job.allowed(metricWindows, a.metric, minutes)) continue;
        for (long e = pane + 1; e <= pane + minutes / 15; e++) {
          if (e * PANE * 1000 > cutoffUs) continue;
          String key = a.metric + "|" + a.dimension + "|" + minutes + "|" + e * PANE * 1000;
          ids.computeIfAbsent(key, k -> new HashSet<>()).add(a.id);
          if (!a.source.isEmpty()) sources.computeIfAbsent(key, k -> new HashSet<>()).add(a.source);
        }
      }
    }
    Map<String, long[]> expected = new TreeMap<>();
    for (Map.Entry<String, Set<String>> e : ids.entrySet())
      expected.put(e.getKey(), new long[] {e.getValue().size(), sources.getOrDefault(e.getKey(), Set.of()).size()});
    return expected;
  }

  static Map<String, long[]> run(List<Job.Atom> atoms, String mode, HashMap<String, HashSet<Integer>> metricWindows, long cutoffUs) throws Exception {
    StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
    env.setParallelism(2);
    DataStream<Job.Atom> stream = env.fromData(atoms).assignTimestampsAndWatermarks(
      WatermarkStrategy.<Job.Atom>forBoundedOutOfOrderness(Duration.ofMinutes(20)).withTimestampAssigner((a, t) -> a.ts));
    Map<String, long[]> observed = new TreeMap<>();
    try (CloseableIterator<Job.Out> it = Job.news(stream, mode, WINDOWS, metricWindows, cutoffUs).out.executeAndCollect()) {
      while (it.hasNext()) {
        Job.Out o = it.next();
        String key = o.metric + "|" + o.dimension + "|" + o.window_minutes + "|" + o.window_end;
        assertNull(observed.put(key, new long[] {o.count, o.sources}), "duplicate logical key " + key);
      }
    }
    return observed;
  }

  static void assertSame(Map<String, long[]> expected, Map<String, long[]> observed) {
    assertEquals(expected.keySet(), observed.keySet());
    for (String key : expected.keySet()) assertArrayEquals(expected.get(key), observed.get(key), key);
  }

  @Test void incrementalEqualsNaiveAndBruteForce() throws Exception {
    List<Job.Atom> atoms = randomAtoms(7, 3000);
    HashMap<String, HashSet<Integer>> metricWindows = Job.metricWindows("media=15,60");
    long cutoffUs = (atoms.get(atoms.size() - 1).ts - 6 * 3600_000L) * 1000L;
    Map<String, long[]> expected = bruteForce(atoms, metricWindows, cutoffUs);
    assertFalse(expected.isEmpty());
    assertSame(expected, run(atoms, "incremental", metricWindows, cutoffUs));
    assertSame(expected, run(atoms, "naive", metricWindows, cutoffUs));
    assertSame(expected, run(atoms, "cascading", metricWindows, cutoffUs));
  }
}
