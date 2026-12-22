package com.linkedin.openhouse.optimizer.metrics;

import com.linkedin.openhouse.optimizer.db.OperationType;
import lombok.Value;

/**
 * Code-registered specification for one {@code (source, metric)} series exported by {@link
 * TableMetricsExporter}.
 *
 * <p>{@code source} identifies the producer that emitted the metric (e.g. Phase 0 workers such as
 * {@code ORPHAN_FILES_DELETION} or {@code TABLE_STATS_COLLECTION}, and later policy evaluators
 * deriving metrics from {@code table_stats} / disk index). SLO deadlines and freshness windows are
 * evaluated at query time in MDM/Observe from the exported cumulative buckets rather than baked
 * into code or service config.
 */
@Value
public class TableMetricSpec {

  String source;
  String metric;
  Mode mode;

  public enum Mode {
    /**
     * Value is a {@code due_at} epoch timestamp in milliseconds. Exports cumulative {@code
     * due.within.tables} and {@code fresh.within.tables} counts across {@code le} in {@code 1h, 6h,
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

  public static TableMetricSpec ageBuckets(String source, String metric) {
    return new TableMetricSpec(source, metric, Mode.AGE_BUCKETS);
  }

  public static TableMetricSpec ageBuckets(OperationType operationType, String metric) {
    return ageBuckets(operationType.name(), metric);
  }

  public static TableMetricSpec sum(String source, String metric) {
    return new TableMetricSpec(source, metric, Mode.SUM);
  }

  public static TableMetricSpec sum(OperationType operationType, String metric) {
    return sum(operationType.name(), metric);
  }
}
