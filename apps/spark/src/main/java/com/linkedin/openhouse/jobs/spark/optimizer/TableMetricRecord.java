package com.linkedin.openhouse.jobs.spark.optimizer;

import com.linkedin.openhouse.optimizer.client.model.TableMetric;
import java.time.Instant;
import java.time.ZoneOffset;
import javax.annotation.Nullable;

/**
 * Common interface for worker-reported SLO observations.
 *
 * <p>All observations flatten to the same generic {@code (metric, value, unit, observedAt)} wire
 * record ({@link TableMetric}) so new metrics (such as DLO ratios or file counts) need no OpenAPI,
 * database, or Kafka schema changes. Specific implementations ({@link DueAtMetric}, {@link
 * DueBytesMetric}) fix the metric name and unit at compile time and validate typed inputs; {@link
 * GenericMetric} is the escape hatch for custom metrics.
 */
public interface TableMetricRecord {

  /** Canonical metric name (e.g. {@code due_at}, {@code due_bytes}). */
  String getMetric();

  /** Observed measurement value, or {@code null} when a required state is missing. */
  @Nullable
  Double getValue();

  /** Unit of {@link #getValue()} (e.g. {@code ms}, {@code bytes}, {@code count}, {@code ratio}). */
  String getUnit();

  /** When the worker took the observation; {@code null} defaults to server completion time. */
  @Nullable
  Instant getObservedAt();

  /** Flattens this record to the OpenAPI wire DTO sent on {@code UpdateOperationRequest}. */
  default TableMetric toApiModel() {
    TableMetric api = new TableMetric().metric(getMetric()).value(getValue()).unit(getUnit());
    if (getObservedAt() != null) {
      api.observedAt(getObservedAt().atOffset(ZoneOffset.UTC));
    }
    return api;
  }
}
