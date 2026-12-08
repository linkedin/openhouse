package com.linkedin.openhouse.optimizer.observation;

import com.linkedin.openhouse.optimizer.observation.ObservationMetricSpec.Comparator;
import com.linkedin.openhouse.optimizer.repository.TableObservationsRepository;
import com.linkedin.openhouse.optimizer.repository.TableObservationsRepository.MetricSummary;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import lombok.extern.slf4j.Slf4j;

/**
 * Periodic Micrometer exporter for table-maintenance SLO gauges.
 *
 * <p>Consumes code-registered {@link ObservationMetricSpec} beans and resolves any runtime numeric
 * threshold overrides from {@link ObservationProperties}. Runs one index-only aggregate query per
 * spec over {@code idx_tobs_export} and publishes low-cardinality gauges dimensioned only by {@code
 * (cluster, operation_type, metric)} — never {@code table_uuid}.
 */
@Slf4j
public class ObservationMetricsExporter {

  static final String METRIC_GOOD_TABLES = "optimizer.observations.good.tables";
  static final String METRIC_BAD_TABLES = "optimizer.observations.bad.tables";
  static final String METRIC_STALE_TABLES = "optimizer.observations.stale.tables";
  static final String METRIC_VALUE_SUM = "optimizer.observations.value.sum";
  static final String METRIC_LAST_RUN_EPOCH =
      "optimizer.observations.exporter.last.run.epoch.seconds";
  static final String METRIC_EXPORT_FAILURES = "optimizer.observations.exporter.failures";

  private final TableObservationsRepository observationsRepository;
  private final ObservationProperties properties;
  private final Clock clock;
  private final List<BoundSpec> boundSpecs = new ArrayList<>();
  private final AtomicLong lastRunEpochSeconds = new AtomicLong(0L);
  private final Counter failureCounter;

  public ObservationMetricsExporter(
      TableObservationsRepository observationsRepository,
      ObservationProperties properties,
      List<ObservationMetricSpec> specs,
      MeterRegistry meterRegistry) {
    this(observationsRepository, properties, specs, meterRegistry, Clock.systemUTC());
  }

  ObservationMetricsExporter(
      TableObservationsRepository observationsRepository,
      ObservationProperties properties,
      List<ObservationMetricSpec> specs,
      MeterRegistry meterRegistry,
      Clock clock) {
    this.observationsRepository = observationsRepository;
    this.properties = properties;
    this.clock = clock;

    String cluster = properties.getClusterId();
    if (specs != null) {
      for (ObservationMetricSpec spec : specs) {
        SpecGauges g = new SpecGauges();
        String opType = spec.getOperationType().name();
        String metric = spec.getMetric();
        if (spec.getComparator() != Comparator.NONE) {
          Gauge.builder(METRIC_GOOD_TABLES, g.goodTables, AtomicLong::get)
              .tag("cluster", cluster)
              .tag("operation_type", opType)
              .tag("metric", metric)
              .register(meterRegistry);
          Gauge.builder(METRIC_BAD_TABLES, g.badTables, AtomicLong::get)
              .tag("cluster", cluster)
              .tag("operation_type", opType)
              .tag("metric", metric)
              .register(meterRegistry);
        }
        Gauge.builder(METRIC_STALE_TABLES, g.staleTables, AtomicLong::get)
            .tag("cluster", cluster)
            .tag("operation_type", opType)
            .tag("metric", metric)
            .register(meterRegistry);
        Gauge.builder(METRIC_VALUE_SUM, g.valueSum, AtomicReference::get)
            .tag("cluster", cluster)
            .tag("operation_type", opType)
            .tag("metric", metric)
            .register(meterRegistry);
        boundSpecs.add(new BoundSpec(spec, g));
      }
    }
    Gauge.builder(METRIC_LAST_RUN_EPOCH, lastRunEpochSeconds, AtomicLong::get)
        .tag("cluster", cluster)
        .register(meterRegistry);
    this.failureCounter =
        Counter.builder(METRIC_EXPORT_FAILURES).tag("cluster", cluster).register(meterRegistry);
  }

  /** Refresh all gauges from {@code table_observations}. Exceptions are caught and counted. */
  public void exportOnce() {
    Instant now = clock.instant();
    boolean anyFailure = false;
    for (BoundSpec bound : boundSpecs) {
      ObservationMetricSpec spec = bound.spec;
      try {
        Instant freshnessCutoff = now.minusMillis(properties.resolveFreshnessWindowMs(spec));
        MetricSummary summary = querySpec(spec, freshnessCutoff);
        SpecGauges g = bound.gauges;
        g.goodTables.set(summary != null ? summary.getGoodCount() : 0L);
        g.badTables.set(summary != null ? summary.getBadCount() : 0L);
        g.staleTables.set(summary != null ? summary.getStaleCount() : 0L);
        g.valueSum.set(summary != null ? summary.getFreshSum() : 0.0);
      } catch (RuntimeException e) {
        anyFailure = true;
        failureCounter.increment();
        log.warn(
            "Failed to export observation metrics for operationType={} metric={}",
            spec.getOperationType(),
            spec.getMetric(),
            e);
      }
    }
    if (!anyFailure) {
      lastRunEpochSeconds.set(now.getEpochSecond());
    }
  }

  private MetricSummary querySpec(ObservationMetricSpec spec, Instant freshnessCutoff) {
    Double threshold = properties.resolveThreshold(spec);
    if (spec.getComparator() == Comparator.LTE && threshold != null) {
      return observationsRepository.summarizeLte(
          spec.getOperationType(), spec.getMetric(), freshnessCutoff, threshold);
    }
    if (spec.getComparator() == Comparator.GTE && threshold != null) {
      return observationsRepository.summarizeGte(
          spec.getOperationType(), spec.getMetric(), freshnessCutoff, threshold);
    }
    return observationsRepository.summarizeAggregate(
        spec.getOperationType(), spec.getMetric(), freshnessCutoff);
  }

  private static final class BoundSpec {
    final ObservationMetricSpec spec;
    final SpecGauges gauges;

    BoundSpec(ObservationMetricSpec spec, SpecGauges gauges) {
      this.spec = spec;
      this.gauges = gauges;
    }
  }

  private static final class SpecGauges {
    final AtomicLong goodTables = new AtomicLong(0L);
    final AtomicLong badTables = new AtomicLong(0L);
    final AtomicLong staleTables = new AtomicLong(0L);
    final AtomicReference<Double> valueSum = new AtomicReference<>(0.0);
  }
}
