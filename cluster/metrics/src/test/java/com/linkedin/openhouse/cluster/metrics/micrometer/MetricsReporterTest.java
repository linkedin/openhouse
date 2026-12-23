package com.linkedin.openhouse.cluster.metrics.micrometer;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.io.IOException;
import java.util.Collections;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class MetricsReporterTest {

  @Test
  void testCallWithStatsReturnsValueAndRecordsTimer() {
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    MetricsReporter reporter =
        new MetricsReporter(registry, "test_prefix", Collections.emptyList());

    String result = reporter.callWithStats(() -> "ok", "op", "tagKey", "tagVal");

    Assertions.assertEquals("ok", result);
    Assertions.assertEquals(
        1, registry.get("test_prefix_op").tag("tagKey", "tagVal").timer().count());
  }

  @Test
  void testCallWithStatsPropagatesCheckedExceptionAndRecordsTimer() {
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    MetricsReporter reporter =
        new MetricsReporter(registry, "test_prefix", Collections.emptyList());

    IOException thrown =
        Assertions.assertThrows(
            IOException.class,
            () ->
                reporter.callWithStats(
                    () -> {
                      throw new IOException("boom");
                    },
                    "op"));

    Assertions.assertEquals("boom", thrown.getMessage());
    Assertions.assertEquals(1, registry.get("test_prefix_op").timer().count());
  }

  @Test
  void testRunWithStatsExecutesAndRecordsTimer() {
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    MetricsReporter reporter =
        new MetricsReporter(registry, "test_prefix", Collections.emptyList());
    boolean[] ran = {false};

    reporter.runWithStats(() -> ran[0] = true, "op", "tagKey", "tagVal");

    Assertions.assertTrue(ran[0]);
    Assertions.assertEquals(
        1, registry.get("test_prefix_op").tag("tagKey", "tagVal").timer().count());
  }

  @Test
  void testRunWithStatsPropagatesCheckedExceptionAndRecordsTimer() {
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    MetricsReporter reporter =
        new MetricsReporter(registry, "test_prefix", Collections.emptyList());

    IOException thrown =
        Assertions.assertThrows(
            IOException.class,
            () ->
                reporter.runWithStats(
                    () -> {
                      throw new IOException("boom");
                    },
                    "op"));

    Assertions.assertEquals("boom", thrown.getMessage());
    Assertions.assertEquals(1, registry.get("test_prefix_op").timer().count());
  }
}
