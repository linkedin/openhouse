package com.linkedin.openhouse.optimizer.metrics;

import com.linkedin.openhouse.optimizer.db.OperationType;
import com.linkedin.openhouse.optimizer.model.MetricDto;
import java.util.Optional;
import lombok.Value;

/**
 * Code-registered specification for one {@code (source, metric)} series exported by {@link
 * TableMetricsExporter} and seeded on first table registration.
 *
 * <p>{@code source} identifies the producer that emitted the metric (e.g. Phase 0 workers such as
 * {@code ORPHAN_FILES_DELETION} or {@code TABLE_STATS_COLLECTION}, and later policy evaluators
 * deriving metrics from {@code table_stats} / disk index). SLO deadlines and freshness windows are
 * evaluated at query time in MDM/Observe from the exported cumulative buckets rather than baked
 * into code or service config.
 *
 * <p>{@code unit} is the only unit the series accepts: {@link #violation} lets the callback path
 * reject a mismatched or malformed observation before it is persisted or published. Metrics with no
 * registered spec are not checked and keep producer-defined units.
 */
@Value
public class TableMetricSpec {

  /** Micrometer counter of observations dropped by validation, tagged by {@code reason}. */
  public static final String METRIC_VALIDATION_DROPPED = "optimizer.metrics.validation.dropped";

  String source;
  String metric;
  String unit;
  Mode mode;

  public enum Mode {
    /**
     * Value is a {@code due_at} epoch timestamp in milliseconds. Exports cumulative {@code
     * compliant.tables} and {@code observed.tables} counts across {@code le} in {@code 1h, 3h, 6h,
     * 12h, 24h, 48h, 72h, 7d, 14d}, plus {@code total.tables} and {@code broken.tables} ({@code
     * value <= 0}). Both compliance deadlines and freshness windows are selected at query time.
     */
    AGE_BUCKETS,
    /**
     * Aggregate sum over all live rows ({@code value.sum} and {@code total.tables}), e.g. {@code
     * due_bytes}.
     */
    SUM
  }

  /**
   * Returns the drop reason when {@code obs} breaks this series' contract: a unit other than {@link
   * #getUnit()}, or a value that is non-finite or negative ({@code null} is valid: caught up).
   */
  public Optional<String> violation(MetricDto obs) {
    if (!unit.equals(obs.getUnit())) {
      return Optional.of("unit_mismatch");
    }
    Double value = obs.getValue();
    if (value != null && (!Double.isFinite(value) || value < 0)) {
      return Optional.of("invalid_value");
    }
    return Optional.empty();
  }

  public static TableMetricSpec ageBuckets(String source, String metric) {
    return new TableMetricSpec(source, metric, TableMetrics.UNIT_EPOCH_MS, Mode.AGE_BUCKETS);
  }

  public static TableMetricSpec ageBuckets(OperationType operationType, String metric) {
    return ageBuckets(operationType.name(), metric);
  }

  public static TableMetricSpec sum(String source, String metric, String unit) {
    return new TableMetricSpec(source, metric, unit, Mode.SUM);
  }

  public static TableMetricSpec sum(OperationType operationType, String metric, String unit) {
    return sum(operationType.name(), metric, unit);
  }

  public static TableMetricSpec sum(String source, String metric) {
    return sum(source, metric, TableMetrics.UNIT_COUNT);
  }

  public static TableMetricSpec sum(OperationType operationType, String metric) {
    return sum(operationType.name(), metric, TableMetrics.UNIT_COUNT);
  }
}
