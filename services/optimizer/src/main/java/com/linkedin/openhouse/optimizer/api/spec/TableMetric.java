package com.linkedin.openhouse.optimizer.api.spec;

import com.linkedin.openhouse.optimizer.model.MetricDto;
import java.time.Instant;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * Single generic {@code (metric, value, unit)} observation measurement sent over the optimizer HTTP
 * API.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class TableMetric {

  /** Metric name (e.g. {@code due_at}, {@code due_bytes}). Required. */
  private String metric;

  /** Observed measurement value; {@code null} when caught up (e.g. {@code due_at=null}). */
  private Double value;

  /**
   * Unit of {@link #value} (e.g. {@code epoch_ms}, {@code bytes}, {@code count}, {@code ratio}).
   * Required.
   */
  private String unit;

  /** When the worker took the observation; defaults to server completion time if omitted. */
  private Instant observedAt;

  /** Convert to the internal-model counterpart. */
  public MetricDto toModel() {
    return MetricDto.builder()
        .metric(metric)
        .value(value)
        .unit(unit)
        .observedAt(observedAt)
        .build();
  }
}
