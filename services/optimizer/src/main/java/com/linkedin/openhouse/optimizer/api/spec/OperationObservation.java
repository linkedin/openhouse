package com.linkedin.openhouse.optimizer.api.spec;

import com.linkedin.openhouse.optimizer.model.OperationObservationDto;
import java.time.Instant;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * Single generic {@code (metric, value, unit)} observation reported by a worker on {@link
 * UpdateOperationRequest}.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class OperationObservation {

  /** Metric name (e.g. {@code overdue_time}, {@code overdue_bytes}). Required. */
  private String metric;

  /** Observed measurement value; {@code null} when a required state is missing. */
  private Double value;

  /**
   * Unit of {@link #value} (e.g. {@code ms}, {@code bytes}, {@code count}, {@code ratio}).
   * Required.
   */
  private String unit;

  /** When the worker took the observation; defaults to server completion time if omitted. */
  private Instant observedAt;

  /** Convert to the internal-model counterpart. */
  public OperationObservationDto toModel() {
    return OperationObservationDto.builder()
        .metric(metric)
        .value(value)
        .unit(unit)
        .observedAt(observedAt)
        .build();
  }
}
