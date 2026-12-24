package com.linkedin.openhouse.optimizer.metrics;

import static org.assertj.core.api.Assertions.assertThat;

import com.linkedin.openhouse.optimizer.db.OperationType;
import com.linkedin.openhouse.optimizer.model.MetricDto;
import org.junit.jupiter.api.Test;

class TableMetricSpecTest {

  private static final TableMetricSpec DUE_AT =
      TableMetricSpec.ageBuckets(OperationType.ORPHAN_FILES_DELETION, TableMetrics.DUE_AT);
  private static final TableMetricSpec DUE_BYTES =
      TableMetricSpec.sum(
          OperationType.ORPHAN_FILES_DELETION, TableMetrics.DUE_BYTES, TableMetrics.UNIT_BYTES);

  @Test
  void violation_acceptsExpectedUnitIncludingCaughtUpNullAndBrokenZero() {
    assertThat(DUE_AT.violation(metric(TableMetrics.DUE_AT, null, TableMetrics.UNIT_EPOCH_MS)))
        .isEmpty();
    assertThat(DUE_AT.violation(metric(TableMetrics.DUE_AT, 0.0, TableMetrics.UNIT_EPOCH_MS)))
        .isEmpty();
    assertThat(DUE_BYTES.violation(metric(TableMetrics.DUE_BYTES, 1024.0, TableMetrics.UNIT_BYTES)))
        .isEmpty();
  }

  @Test
  void violation_rejectsWrongUnitAndMalformedValues() {
    assertThat(DUE_AT.violation(metric(TableMetrics.DUE_AT, 1.7e9, "epoch_s")))
        .contains("unit_mismatch");
    assertThat(DUE_BYTES.violation(metric(TableMetrics.DUE_BYTES, 1.0, "KB")))
        .contains("unit_mismatch");
    assertThat(DUE_BYTES.violation(metric(TableMetrics.DUE_BYTES, -1.0, TableMetrics.UNIT_BYTES)))
        .contains("invalid_value");
    assertThat(
            DUE_AT.violation(metric(TableMetrics.DUE_AT, Double.NaN, TableMetrics.UNIT_EPOCH_MS)))
        .contains("invalid_value");
    assertThat(
            DUE_AT.violation(
                metric(TableMetrics.DUE_AT, Double.POSITIVE_INFINITY, TableMetrics.UNIT_EPOCH_MS)))
        .contains("invalid_value");
  }

  private static MetricDto metric(String name, Double value, String unit) {
    return MetricDto.builder().metric(name).value(value).unit(unit).build();
  }
}
