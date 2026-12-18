package com.linkedin.openhouse.optimizer.metrics;

import com.linkedin.openhouse.optimizer.db.OperationType;
import lombok.Value;

/**
 * Code-registered specification for one {@code (source, metric)} series exported by {@link
 * TableMetricsExporter}.
 *
 * <p>{@code source} identifies the producer that emitted the health observation (e.g. Phase 0
 * workers such as {@code ORPHAN_FILES_DELETION} or {@code TABLE_STATS_COLLECTION}, and later policy
 * evaluators deriving observations from {@code table_stats} / disk index). Code owns the contract
 * (which sources and metrics exist, and whether higher or lower is good); {@link
 * TableMetricsProperties} owns only runtime numeric overrides ({@code threshold} and {@code
 * freshnessWindowMs}).
 */
@Value
public class TableMetricSpec {

  String source;
  String metric;
  Comparator comparator;
  Double defaultThreshold;
  long defaultFreshnessWindowMs;

  public enum Comparator {
    /**
     * Value is a {@code due_at} epoch timestamp in milliseconds. Exports cumulative age-bucketed
     * table counts ({@code le} in {@code 0, 1h, 6h, 12h, 24h, 48h, 72h, 7d, 14d}), plus {@code
     * total}, {@code broken} ({@code value <= 0}), and {@code stale} counts so MDM/Observe
     * evaluates SLO budgets and multi-tier targets on the query side.
     */
    AGE_BUCKETS,
    /** {@code value <= threshold} is good. */
    LTE,
    /** {@code value >= threshold} is good. */
    GTE,
    /** Aggregate-only: exports {@code value.sum} and {@code stale.tables}, no good/bad split. */
    NONE
  }

  public static TableMetricSpec ageBuckets(
      String source, String metric, long defaultFreshnessWindowMs) {
    return new TableMetricSpec(
        source, metric, Comparator.AGE_BUCKETS, null, defaultFreshnessWindowMs);
  }

  public static TableMetricSpec ageBuckets(
      OperationType operationType, String metric, long defaultFreshnessWindowMs) {
    return ageBuckets(operationType.name(), metric, defaultFreshnessWindowMs);
  }

  public static TableMetricSpec lte(
      String source, String metric, double defaultThreshold, long defaultFreshnessWindowMs) {
    return new TableMetricSpec(
        source, metric, Comparator.LTE, defaultThreshold, defaultFreshnessWindowMs);
  }

  public static TableMetricSpec lte(
      OperationType operationType,
      String metric,
      double defaultThreshold,
      long defaultFreshnessWindowMs) {
    return lte(operationType.name(), metric, defaultThreshold, defaultFreshnessWindowMs);
  }

  public static TableMetricSpec gte(
      String source, String metric, double defaultThreshold, long defaultFreshnessWindowMs) {
    return new TableMetricSpec(
        source, metric, Comparator.GTE, defaultThreshold, defaultFreshnessWindowMs);
  }

  public static TableMetricSpec gte(
      OperationType operationType,
      String metric,
      double defaultThreshold,
      long defaultFreshnessWindowMs) {
    return gte(operationType.name(), metric, defaultThreshold, defaultFreshnessWindowMs);
  }

  public static TableMetricSpec aggregateOnly(
      String source, String metric, long defaultFreshnessWindowMs) {
    return new TableMetricSpec(source, metric, Comparator.NONE, null, defaultFreshnessWindowMs);
  }

  public static TableMetricSpec aggregateOnly(
      OperationType operationType, String metric, long defaultFreshnessWindowMs) {
    return aggregateOnly(operationType.name(), metric, defaultFreshnessWindowMs);
  }
}
