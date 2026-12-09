package com.linkedin.openhouse.optimizer.observation;

import com.linkedin.openhouse.optimizer.db.OperationType;
import lombok.Value;

/**
 * Code-registered specification for one {@code (scope, metric)} series exported by {@link
 * ObservationMetricsExporter}.
 *
 * <p>{@code scope} identifies the producer or maintenance domain (e.g. {@code
 * ORPHAN_FILES_DELETION}, {@code TABLE_STATS_COLLECTION}, {@code DISK_INDEX}, {@code
 * CLIENT_QUERY}). Code owns the contract (which scopes and metrics exist, and whether higher or
 * lower is good); {@link ObservationProperties} owns only runtime numeric overrides ({@code
 * threshold} and {@code freshnessWindowMs}).
 */
@Value
public class ObservationMetricSpec {

  String scope;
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

  public static ObservationMetricSpec ageBuckets(
      String scope, String metric, long defaultFreshnessWindowMs) {
    return new ObservationMetricSpec(
        scope, metric, Comparator.AGE_BUCKETS, null, defaultFreshnessWindowMs);
  }

  public static ObservationMetricSpec ageBuckets(
      OperationType operationType, String metric, long defaultFreshnessWindowMs) {
    return ageBuckets(operationType.name(), metric, defaultFreshnessWindowMs);
  }

  public static ObservationMetricSpec lte(
      String scope, String metric, double defaultThreshold, long defaultFreshnessWindowMs) {
    return new ObservationMetricSpec(
        scope, metric, Comparator.LTE, defaultThreshold, defaultFreshnessWindowMs);
  }

  public static ObservationMetricSpec lte(
      OperationType operationType,
      String metric,
      double defaultThreshold,
      long defaultFreshnessWindowMs) {
    return lte(operationType.name(), metric, defaultThreshold, defaultFreshnessWindowMs);
  }

  public static ObservationMetricSpec gte(
      String scope, String metric, double defaultThreshold, long defaultFreshnessWindowMs) {
    return new ObservationMetricSpec(
        scope, metric, Comparator.GTE, defaultThreshold, defaultFreshnessWindowMs);
  }

  public static ObservationMetricSpec gte(
      OperationType operationType,
      String metric,
      double defaultThreshold,
      long defaultFreshnessWindowMs) {
    return gte(operationType.name(), metric, defaultThreshold, defaultFreshnessWindowMs);
  }

  public static ObservationMetricSpec aggregateOnly(
      String scope, String metric, long defaultFreshnessWindowMs) {
    return new ObservationMetricSpec(
        scope, metric, Comparator.NONE, null, defaultFreshnessWindowMs);
  }

  public static ObservationMetricSpec aggregateOnly(
      OperationType operationType, String metric, long defaultFreshnessWindowMs) {
    return aggregateOnly(operationType.name(), metric, defaultFreshnessWindowMs);
  }
}
