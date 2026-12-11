package com.linkedin.openhouse.optimizer.batchjobs.cleanup.jobrow;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.linkedin.openhouse.optimizer.batchjobs.batch.BatchResult;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.TreeMap;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;

public class JobRowCleanupJobTest {

  private static final Instant NOW = Instant.parse("2026-12-01T00:00:00Z");
  private static final long OLD = NOW.minus(Duration.ofDays(31)).toEpochMilli();
  private static final long RECENT = NOW.minus(Duration.ofDays(29)).toEpochMilli();

  /** In-memory repository applying the same predicate as the SQL queries. */
  private static class FakeStore implements JobRowCleanupRepository {
    final TreeMap<String, Object[]> rows = new TreeMap<>();
    final List<Integer> selectLimits = new ArrayList<>();

    void add(String jobId, String state, Long creationTimeMs) {
      rows.put(jobId, new Object[] {state, creationTimeMs});
    }

    boolean expired(String jobId, long cutoffMs) {
      Object[] row = rows.get(jobId);
      return row != null && row[1] != null && (Long) row[1] < cutoffMs;
    }

    @Override
    public List<String> findExpiredJobIds(String afterJobId, long cutoffMs, int limit) {
      selectLimits.add(limit);
      return rows.tailMap(afterJobId, false).keySet().stream()
          .filter(id -> expired(id, cutoffMs))
          .limit(limit)
          .collect(Collectors.toList());
    }

    @Override
    public int deleteExpiredJobs(List<String> jobIds, long cutoffMs) {
      int deleted = 0;
      for (String id : jobIds) {
        if (expired(id, cutoffMs)) {
          rows.remove(id);
          deleted++;
        }
      }
      return deleted;
    }
  }

  private static JobRowCleanupProperties props() {
    JobRowCleanupProperties props = new JobRowCleanupProperties();
    props.setSleepBetweenBatchesMs(0);
    return props;
  }

  private static JobRowCleanupProperties deleting(int batchSize) {
    JobRowCleanupProperties props = props();
    props.setDryRun(false);
    props.setBatchSize(batchSize);
    return props;
  }

  private static BatchResult run(FakeStore store, JobRowCleanupProperties props) throws Exception {
    return run(store, props, Clock.fixed(NOW, ZoneOffset.UTC));
  }

  private static BatchResult run(FakeStore store, JobRowCleanupProperties props, Clock clock)
      throws Exception {
    return new JobRowCleanupJob(props, store, clock, ms -> {}).run();
  }

  private static FakeStore storeWithMixedRows() {
    FakeStore store = new FakeStore();
    store.add("a_1", "SUCCEEDED", OLD);
    store.add("a_2", "FAILED", OLD);
    store.add("a_3", "RUNNING", OLD);
    store.add("a_4", "SUCCEEDED", RECENT);
    store.add("a_5", "CANCELLED", OLD);
    store.add("a_6", "SKIPPED", null);
    store.add("a_7", "SKIPPED", OLD);
    store.add("a_8", "QUEUED", OLD);
    return store;
  }

  @Test
  public void testDryRunByDefaultDeletesNothing() throws Exception {
    FakeStore store = storeWithMixedRows();
    BatchResult result = run(store, props());
    assertEquals(6, result.getMatched());
    assertEquals(0, result.getProcessed());
    assertTrue(result.isCompleted());
    assertEquals(8, store.rows.size());
  }

  @Test
  public void testDeletesExpiredRowsInAnyState() throws Exception {
    FakeStore store = storeWithMixedRows();
    BatchResult result = run(store, deleting(2));
    assertEquals(6, result.getProcessed());
    assertTrue(result.isCompleted());
    assertEquals(Arrays.asList("a_4", "a_6"), new ArrayList<>(store.rows.keySet()));
  }

  @Test
  public void testConfiguredRetention() throws Exception {
    FakeStore store = storeWithMixedRows();
    JobRowCleanupProperties props = deleting(1000);
    props.setRetentionDays(1);
    run(store, props);
    assertEquals(Arrays.asList("a_6"), new ArrayList<>(store.rows.keySet()));
  }

  @Test
  public void testStopsAtMaxRowsPerRunAndNextRunContinues() throws Exception {
    FakeStore store = new FakeStore();
    for (int i = 0; i < 25; i++) {
      store.add(String.format("job_%02d", i), "SUCCEEDED", OLD);
    }
    JobRowCleanupProperties props = deleting(4);
    props.setMaxRowsPerRun(10);
    BatchResult result = run(store, props);
    assertEquals(10, result.getProcessed());
    assertEquals(3, result.getBatches());
    assertFalse(result.isCompleted());
    assertEquals(Arrays.asList(4, 4, 2), store.selectLimits);
    assertEquals(15, store.rows.size());

    run(store, deleting(4));
    assertTrue(store.rows.isEmpty());
  }

  @Test
  public void testStopsAtMaxRuntime() throws Exception {
    FakeStore store = new FakeStore();
    for (int i = 0; i < 10; i++) {
      store.add("job_" + i, "SUCCEEDED", OLD);
    }
    // Each clock read advances 30 minutes; the deadline is 45 minutes after start.
    Clock clock =
        new Clock() {
          private Instant now = NOW;

          @Override
          public Instant instant() {
            Instant current = now;
            now = now.plus(Duration.ofMinutes(30));
            return current;
          }

          @Override
          public ZoneOffset getZone() {
            return ZoneOffset.UTC;
          }

          @Override
          public Clock withZone(ZoneId zone) {
            return this;
          }
        };
    BatchResult result = run(store, deleting(1), clock);
    assertEquals(1, result.getBatches());
    assertFalse(result.isCompleted());
  }

  @Test
  public void testPropertyDefaultsAndValidation() {
    JobRowCleanupProperties props = new JobRowCleanupProperties();
    assertTrue(props.isDryRun());
    assertEquals(30, props.getRetentionDays());
    props.validate();

    FakeStore store = storeWithMixedRows();
    JobRowCleanupProperties zeroRetention = props();
    zeroRetention.setRetentionDays(0);
    assertThrows(IllegalArgumentException.class, () -> run(store, zeroRetention));
    assertThrows(IllegalArgumentException.class, () -> run(store, deleting(20_000)));
    assertEquals(8, store.rows.size());
  }
}
