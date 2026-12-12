package com.linkedin.openhouse.optimizer.model;

import java.time.Instant;
import lombok.Builder;
import lombok.Value;

/**
 * Worker-reported observation attached to an operation completion callback. Carries only the
 * measurement itself ({@code metric}, {@code value}, {@code unit}, and optional {@code
 * observedAt}); the optimizer enriches table identity and {@code jobId} from the authoritative
 * operation row before publishing to {@link
 * com.linkedin.openhouse.optimizer.observation.ObservationPublisher}.
 */
@Value
@Builder(toBuilder = true)
public class OperationObservationDto {

  /** Metric name (e.g. {@code overdue_time}, {@code overdue_bytes}). */
  String metric;

  /** Observed measurement value; {@code null} when a required state is missing. */
  Double value;

  /** Unit of {@link #value} (e.g. {@code ms}, {@code bytes}, {@code count}, {@code ratio}). */
  String unit;

  /** When the worker took the observation; defaults to server completion time when {@code null}. */
  Instant observedAt;
}
