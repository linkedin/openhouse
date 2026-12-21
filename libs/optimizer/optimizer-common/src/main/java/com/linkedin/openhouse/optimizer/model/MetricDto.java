package com.linkedin.openhouse.optimizer.model;

import java.time.Instant;
import lombok.Builder;
import lombok.NonNull;
import lombok.Value;

/**
 * Unenriched {@code (metric, value, unit, observedAt)} measurement reported by an observation
 * producer (for example, attached to an operation completion callback). The optimizer enriches
 * table identity and {@code source} before publishing {@link TableMetricDto} through {@link
 * com.linkedin.openhouse.optimizer.metrics.TableMetricsPublisher}.
 */
@Value
@Builder(toBuilder = true)
public class MetricDto {

  /** Metric name (e.g. {@code due_at}, {@code due_bytes}). */
  @NonNull String metric;

  /** Observed measurement value; {@code null} when caught up (e.g. {@code due_at=null}). */
  Double value;

  /**
   * Unit of {@link #value} (e.g. {@code epoch_ms}, {@code bytes}, {@code count}, {@code ratio}).
   */
  @NonNull String unit;

  /** When the worker took the observation; defaults to server completion time when {@code null}. */
  Instant observedAt;
}
