package com.linkedin.openhouse.jobs.spark.optimizer;

import com.linkedin.openhouse.optimizer.client.model.TableMetric;
import java.time.Instant;
import java.time.ZoneOffset;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

class TableMetricRecordTest {

  private static final Instant T1 = Instant.parse("2026-12-08T10:00:00Z");

  @Test
  void dueAtObservationFlattensToWireModel() {
    TableMetricRecord caughtUp = DueAtMetric.caughtUp();
    TableMetric caughtUpApi = caughtUp.toApiModel();
    Assertions.assertEquals("due_at", caughtUpApi.getMetric());
    Assertions.assertNull(caughtUpApi.getValue());
    Assertions.assertEquals("epoch_ms", caughtUpApi.getUnit());
    Assertions.assertNull(caughtUpApi.getObservedAt());

    Instant dueAt = Instant.parse("2026-12-08T08:00:00Z");
    TableMetricRecord due = DueAtMetric.at(dueAt, T1);
    TableMetric dueApi = due.toApiModel();
    Assertions.assertEquals("due_at", dueApi.getMetric());
    Assertions.assertEquals((double) dueAt.toEpochMilli(), dueApi.getValue());
    Assertions.assertEquals("epoch_ms", dueApi.getUnit());
    Assertions.assertEquals(T1.atOffset(ZoneOffset.UTC), dueApi.getObservedAt());

    TableMetricRecord broken = DueAtMetric.broken();
    Assertions.assertEquals(0.0, broken.toApiModel().getValue());
    Assertions.assertEquals("epoch_ms", broken.toApiModel().getUnit());
  }

  @Test
  void dueAtRejectsNonPositiveEpoch() {
    Assertions.assertThrows(IllegalArgumentException.class, () -> DueAtMetric.at(Instant.EPOCH));
    Assertions.assertThrows(
        IllegalArgumentException.class, () -> DueAtMetric.at(Instant.ofEpochMilli(-1)));
  }

  @Test
  void dueBytesObservationFlattensToWireModel() {
    TableMetricRecord zero = DueBytesMetric.zero();
    TableMetric zeroApi = zero.toApiModel();
    Assertions.assertEquals("due_bytes", zeroApi.getMetric());
    Assertions.assertEquals(0.0, zeroApi.getValue());
    Assertions.assertEquals("bytes", zeroApi.getUnit());
    Assertions.assertNull(zeroApi.getObservedAt());

    TableMetricRecord due = DueBytesMetric.of(4096L, T1);
    TableMetric dueApi = due.toApiModel();
    Assertions.assertEquals("due_bytes", dueApi.getMetric());
    Assertions.assertEquals(4096.0, dueApi.getValue());
    Assertions.assertEquals("bytes", dueApi.getUnit());
    Assertions.assertEquals(T1.atOffset(ZoneOffset.UTC), dueApi.getObservedAt());

    Assertions.assertNull(DueBytesMetric.missing().toApiModel().getValue());
  }

  @Test
  void dueBytesRejectsNegativeCount() {
    Assertions.assertThrows(IllegalArgumentException.class, () -> DueBytesMetric.of(-10L));
  }

  @Test
  void genericObservationSupportsArbitraryMetricsAndUnits() {
    TableMetricRecord dlo = GenericMetric.of("scan_efficiency_ratio", 0.85, "ratio", T1);
    TableMetric api = dlo.toApiModel();
    Assertions.assertEquals("scan_efficiency_ratio", api.getMetric());
    Assertions.assertEquals(0.85, api.getValue());
    Assertions.assertEquals("ratio", api.getUnit());
    Assertions.assertEquals(T1.atOffset(ZoneOffset.UTC), api.getObservedAt());
  }

  @Test
  void genericObservationRejectsBlankMetricOrUnit() {
    Assertions.assertThrows(
        IllegalArgumentException.class, () -> GenericMetric.of("  ", 1.0, "count"));
    Assertions.assertThrows(
        IllegalArgumentException.class, () -> GenericMetric.of("overhead_files", 1.0, ""));
  }
}
