package com.linkedin.openhouse.jobs.spark.optimizer;

import java.time.Instant;
import java.util.Objects;
import javax.annotation.Nullable;

/**
 * Specific {@link TableMetricRecord} for {@code due_at} as an epoch timestamp in milliseconds
 * ({@code epoch_ms}).
 *
 * <p>Fixes the metric name and unit at compile time:
 *
 * <ul>
 *   <li>{@link #caughtUp()} ({@code null} value): nothing is due under the table's policy.
 *   <li>{@link #at(Instant)}: epoch ms when the table's oldest un-maintained data became due.
 *   <li>{@link #broken()} ({@code 0.0} value, Unix epoch 0): broken/missing state (always overdue).
 * </ul>
 */
public final class DueAtMetric implements TableMetricRecord {

  public static final String METRIC = "due_at";
  public static final String UNIT = "epoch_ms";

  private final Double dueAtEpochMs;
  private final Instant observedAt;

  private DueAtMetric(@Nullable Double dueAtEpochMs, @Nullable Instant observedAt) {
    this.dueAtEpochMs = dueAtEpochMs;
    this.observedAt = observedAt;
  }

  /** Nothing is due under the table's policy (caught up). */
  public static DueAtMetric caughtUp() {
    return new DueAtMetric(null, null);
  }

  public static DueAtMetric caughtUp(@Nullable Instant observedAt) {
    return new DueAtMetric(null, observedAt);
  }

  /** Oldest un-maintained data became due at {@code dueAt}. */
  public static DueAtMetric at(Instant dueAt) {
    return at(dueAt, null);
  }

  public static DueAtMetric at(Instant dueAt, @Nullable Instant observedAt) {
    Objects.requireNonNull(dueAt, "dueAt must not be null");
    long epochMs = dueAt.toEpochMilli();
    if (epochMs <= 0L) {
      throw new IllegalArgumentException(
          "dueAt must be after Unix epoch (use broken() for 0 sentinel): " + dueAt);
    }
    return new DueAtMetric((double) epochMs, observedAt);
  }

  /** Broken or missing required state (e.g. missing replica) — encoded as epoch 0. */
  public static DueAtMetric broken() {
    return new DueAtMetric(0.0, null);
  }

  public static DueAtMetric broken(@Nullable Instant observedAt) {
    return new DueAtMetric(0.0, observedAt);
  }

  @Override
  public String getMetric() {
    return METRIC;
  }

  @Override
  @Nullable
  public Double getValue() {
    return dueAtEpochMs;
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
    if (!(o instanceof DueAtMetric)) {
      return false;
    }
    DueAtMetric that = (DueAtMetric) o;
    return Objects.equals(dueAtEpochMs, that.dueAtEpochMs)
        && Objects.equals(observedAt, that.observedAt);
  }

  @Override
  public int hashCode() {
    return Objects.hash(METRIC, UNIT, dueAtEpochMs, observedAt);
  }

  @Override
  public String toString() {
    return "DueAtMetric{dueAtEpochMs=" + dueAtEpochMs + ", observedAt=" + observedAt + "}";
  }
}
