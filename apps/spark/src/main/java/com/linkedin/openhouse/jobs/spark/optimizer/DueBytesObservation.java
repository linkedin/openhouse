package com.linkedin.openhouse.jobs.spark.optimizer;

import java.time.Instant;
import java.util.Objects;
import javax.annotation.Nullable;

/**
 * Specific {@link ObservationRecord} for {@code due_bytes} in bytes ({@code bytes}).
 *
 * <p>Fixes the metric name and unit at compile time and accepts a non-negative byte count (or
 * {@link #missing()} when required state is absent).
 */
public final class DueBytesObservation implements ObservationRecord {

  public static final String METRIC = "due_bytes";
  public static final String UNIT = "bytes";

  private final Double valueBytes;
  private final Instant observedAt;

  private DueBytesObservation(@Nullable Double valueBytes, @Nullable Instant observedAt) {
    this.valueBytes = valueBytes;
    this.observedAt = observedAt;
  }

  public static DueBytesObservation zero() {
    return new DueBytesObservation(0.0, null);
  }

  public static DueBytesObservation of(long dueBytes) {
    return of(dueBytes, null);
  }

  public static DueBytesObservation of(long dueBytes, @Nullable Instant observedAt) {
    if (dueBytes < 0) {
      throw new IllegalArgumentException("dueBytes must not be negative: " + dueBytes);
    }
    return new DueBytesObservation((double) dueBytes, observedAt);
  }

  public static DueBytesObservation missing() {
    return new DueBytesObservation(null, null);
  }

  public static DueBytesObservation missing(@Nullable Instant observedAt) {
    return new DueBytesObservation(null, observedAt);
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
    if (!(o instanceof DueBytesObservation)) {
      return false;
    }
    DueBytesObservation that = (DueBytesObservation) o;
    return Objects.equals(valueBytes, that.valueBytes)
        && Objects.equals(observedAt, that.observedAt);
  }

  @Override
  public int hashCode() {
    return Objects.hash(METRIC, UNIT, valueBytes, observedAt);
  }

  @Override
  public String toString() {
    return "DueBytesObservation{valueBytes=" + valueBytes + ", observedAt=" + observedAt + "}";
  }
}
