package com.linkedin.openhouse.jobs.spark.optimizer;

import java.time.Instant;
import java.util.Objects;
import javax.annotation.Nullable;

/**
 * Specific {@link TableMetricRecord} for {@code due_bytes} in bytes ({@code bytes}).
 *
 * <p>Fixes the metric name and unit at compile time and accepts a non-negative byte count (or
 * {@link #missing()} when required state is absent).
 */
public final class DueBytesMetric implements TableMetricRecord {

  public static final String METRIC = "due_bytes";
  public static final String UNIT = "bytes";

  private final Double valueBytes;
  private final Instant observedAt;

  private DueBytesMetric(@Nullable Double valueBytes, @Nullable Instant observedAt) {
    this.valueBytes = valueBytes;
    this.observedAt = observedAt;
  }

  public static DueBytesMetric zero() {
    return new DueBytesMetric(0.0, null);
  }

  public static DueBytesMetric of(long dueBytes) {
    return of(dueBytes, null);
  }

  public static DueBytesMetric of(long dueBytes, @Nullable Instant observedAt) {
    if (dueBytes < 0) {
      throw new IllegalArgumentException("dueBytes must not be negative: " + dueBytes);
    }
    return new DueBytesMetric((double) dueBytes, observedAt);
  }

  public static DueBytesMetric missing() {
    return new DueBytesMetric(null, null);
  }

  public static DueBytesMetric missing(@Nullable Instant observedAt) {
    return new DueBytesMetric(null, observedAt);
  }

  @Override
  public String getMetric() {
    return METRIC;
  }

  @Override
  @Nullable
  public Double getValue() {
    return valueBytes;
  }

  @Override
  public String getUnit() {
    return UNIT;
  }

  @Override
  @Nullable
  public Instant getObservedAt() {
    return observedAt;
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (!(o instanceof DueBytesMetric)) {
      return false;
    }
    DueBytesMetric that = (DueBytesMetric) o;
    return Objects.equals(valueBytes, that.valueBytes)
        && Objects.equals(observedAt, that.observedAt);
  }

  @Override
  public int hashCode() {
    return Objects.hash(METRIC, UNIT, valueBytes, observedAt);
  }

  @Override
  public String toString() {
    return "DueBytesMetric{valueBytes=" + valueBytes + ", observedAt=" + observedAt + "}";
  }
}
