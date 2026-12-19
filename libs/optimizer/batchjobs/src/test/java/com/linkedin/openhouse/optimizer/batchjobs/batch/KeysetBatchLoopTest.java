package com.linkedin.openhouse.optimizer.batchjobs.batch;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;

public class KeysetBatchLoopTest {

  /** A clock that only moves when the loop sleeps. */
  private static final class SleepingClock extends Clock {
    private Instant now = Instant.parse("2026-12-01T00:00:00Z");
    private final List<Long> sleeps = new ArrayList<>();

    void sleep(long ms) {
      sleeps.add(ms);
      now = now.plusMillis(ms);
    }

    @Override
    public Instant instant() {
      return now;
    }

    @Override
    public ZoneOffset getZone() {
      return ZoneOffset.UTC;
    }

    @Override
    public Clock withZone(ZoneId zone) {
      return this;
    }
  }

  /** Keys 1..count, of which processing changes every row. */
  private static KeysetBatchLoop.Step<Integer> keys(int count) {
    List<Integer> all = IntStream.rangeClosed(1, count).boxed().collect(Collectors.toList());
    return new KeysetBatchLoop.Step<Integer>() {
      @Override
      public List<Integer> nextKeys(Integer after, int limit) {
        return all.stream().filter(k -> k > after).limit(limit).collect(Collectors.toList());
      }

      @Override
      public int process(List<Integer> batch) {
        return batch.size();
      }
    };
  }

  private static BatchJobProperties props(int batchSize, long sleepMs) {
    BatchJobProperties props = new BatchJobProperties();
    props.setDryRun(false);
    props.setBatchSize(batchSize);
    props.setSleepBetweenBatches(Duration.ofMillis(sleepMs));
    return props;
  }

  @Test
  public void testNoSleepAfterTheBatchThatReachesMaxRowsPerRun() throws Exception {
    BatchJobProperties props = props(2, 100);
    props.setMaxRowsPerRun(4);
    SleepingClock clock = new SleepingClock();
    BatchResult result = new KeysetBatchLoop(props, clock, clock::sleep).run("test", 0, keys(10));
    assertEquals(4, result.getProcessed());
    assertEquals(2, result.getBatches());
    assertFalse(result.isCompleted());
    assertEquals(Collections.singletonList(100L), clock.sleeps);
  }

  @Test
  public void testSleepIsCappedAtTheDeadline() throws Exception {
    BatchJobProperties props = props(2, 120_000);
    props.setMaxRuntime(Duration.ofMinutes(1));
    SleepingClock clock = new SleepingClock();
    BatchResult result = new KeysetBatchLoop(props, clock, clock::sleep).run("test", 0, keys(10));
    assertEquals(1, result.getBatches());
    assertFalse(result.isCompleted());
    assertEquals(Arrays.asList(60_000L), clock.sleeps);
  }
}
