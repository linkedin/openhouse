package com.linkedin.openhouse.optimizer.observation;

import com.linkedin.openhouse.optimizer.db.OperationType;
import lombok.Value;

/**
 * Code-registered specification for one {@code (operationType, metric)} series exported by {@link
 * ObservationMetricsExporter}.
 *
 * <p>Code owns the contract (which operation types and metrics exist, and whether higher or lower
 * is good); {@link ObservationProperties} owns only runtime numeric overrides ({@code threshold}
 * and {@code freshnessWindowMs}).
 */
@Value
public class ObservationMetricSpec {

  OperationType operationType;
  String metric;
  Comparator comparator;
  Double defaultThreshold;
  long defaultFreshnessWindowMs;

  public enum Comparator {
    /** {@code value <= threshold} is good. */
    LTE,
    /** {@code value >= threshold} is good. */
    GTE,
    /** Aggregate-only: exports {@code value.sum} and {@code stale.tables}, no good/bad split. */
    NONE
  }

  public static ObservationMetricSpec lte(
      OperationType operationType,
      String metric,
      double defaultThreshold,
      long defaultFreshnessWindowMs) {
    return new ObservationMetricSpec(
        operationType, metric, Comparator.LTE, defaultThreshold, defaultFreshnessWindowMs);
  }

  public static ObservationMetricSpec gte(
      OperationType operationType,
      String metric,
      double defaultThreshold,
      long defaultFreshnessWindowMs) {
    return new ObservationMetricSpec(
        operationType, metric, Comparator.GTE, defaultThreshold, defaultFreshnessWindowMs);
  }

  public static ObservationMetricSpec aggregateOnly(
      OperationType operationType, String metric, long defaultFreshnessWindowMs) {
    return new ObservationMetricSpec(
        operationType, metric, Comparator.NONE, null, defaultFreshnessWindowMs);
  }
}
