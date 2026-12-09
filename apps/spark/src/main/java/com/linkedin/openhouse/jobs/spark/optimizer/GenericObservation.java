package com.linkedin.openhouse.jobs.spark.optimizer;

import java.time.Instant;
import java.util.Objects;
import javax.annotation.Nullable;
import org.apache.commons.lang3.StringUtils;

/**
 * Generic {@link ObservationRecord} for metrics without a dedicated typed class (e.g. future DLO
 * metrics such as {@code scan_efficiency_ratio} with unit {@code ratio} or {@code
 * overhead_file_count} with unit {@code count}).
 */
public final class GenericObservation implements ObservationRecord {

  private final String metric;
  private final Double value;
  private final String unit;
  private final Instant observedAt;

  private GenericObservation(
      String metric, @Nullable Double value, String unit, @Nullable Instant observedAt) {
    if (StringUtils.isBlank(metric)) {
      throw new IllegalArgumentException("observation metric must not be blank");
    }
    if (StringUtils.isBlank(unit)) {
      throw new IllegalArgumentException("observation unit must not be blank");
    }
    this.metric = metric;
    this.value = value;
    this.unit = unit;
    this.observedAt = observedAt;
  }

  public static GenericObservation of(String metric, @Nullable Double value, String unit) {
    return new GenericObservation(metric, value, unit, null);
  }

  public static GenericObservation of(
      String metric, @Nullable Double value, String unit, @Nullable Instant observedAt) {
    return new GenericObservation(metric, value, unit, observedAt);
  }

  @Override
  public String getMetric() {
    return metric;
  }

  @Override
  @Nullable
  public Double getValue() {
    return value;
  }

  @Override
  public String getUnit() {
    return unit;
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
    if (!(o instanceof GenericObservation)) {
      return false;
    }
    GenericObservation that = (GenericObservation) o;
    return Objects.equals(metric, that.metric)
        && Objects.equals(value, that.value)
        && Objects.equals(unit, that.unit)
        && Objects.equals(observedAt, that.observedAt);
  }

  @Override
  public int hashCode() {
    return Objects.hash(metric, value, unit, observedAt);
  }

  @Override
  public String toString() {
    return "GenericObservation{metric='"
        + metric
        + "', value="
        + value
        + ", unit='"
        + unit
        + "', observedAt="
        + observedAt
        + "}";
  }
}
