package com.linkedin.openhouse.optimizer.observation;

import com.linkedin.openhouse.optimizer.observation.ObservationMetricSpec.Comparator;
import com.linkedin.openhouse.optimizer.repository.TableObservationsRepository;
import com.linkedin.openhouse.optimizer.repository.TableObservationsRepository.AgeBucketSummary;
import com.linkedin.openhouse.optimizer.repository.TableObservationsRepository.MetricSummary;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import lombok.extern.slf4j.Slf4j;

/**
 * Periodic Micrometer exporter for table-maintenance SLO gauges.
 *
 * <p>Consumes code-registered {@link ObservationMetricSpec} beans and resolves any runtime numeric
 * threshold overrides from {@link ObservationProperties}. Runs one index-only aggregate query per
 * spec over {@code idx_table_observations_export} and publishes low-cardinality gauges dimensioned
 * only by {@code (cluster, scope, metric)} — never {@code table_uuid}.
 */
@Slf4j
public class ObservationMetricsExporter {

  static final String METRIC_DUE_WITHIN_TABLES = "optimizer.observations.due.within.tables";
  static final String METRIC_TOTAL_TABLES = "optimizer.observations.total.tables";
  static final String METRIC_BROKEN_TABLES = "optimizer.observations.broken.tables";
  static final String METRIC_GOOD_TABLES = "optimizer.observations.good.tables";
  static final String METRIC_BAD_TABLES = "optimizer.observations.bad.tables";
  static final String METRIC_STALE_TABLES = "optimizer.observations.stale.tables";
  static final String METRIC_VALUE_SUM = "optimizer.observations.value.sum";
  static final String METRIC_LAST_RUN_EPOCH =
      "optimizer.observations.exporter.last.run.epoch.seconds";
  static final String METRIC_EXPORT_FAILURES = "optimizer.observations.exporter.failures";

  static final List<String> AGE_BUCKET_LABELS =
      List.of("0", "1h", "6h", "12h", "24h", "48h", "72h", "7d", "14d");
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
        String scope = spec.getScope();
        String metric = spec.getMetric();
        if (spec.getComparator() == Comparator.AGE_BUCKETS) {
          for (String le : AGE_BUCKET_LABELS) {
            AtomicLong bucket = new AtomicLong(0L);
            g.ageBuckets.put(le, bucket);
            Gauge.builder(METRIC_DUE_WITHIN_TABLES, bucket, AtomicLong::get)
                .tag("cluster", cluster)
                .tag("scope", scope)
                .tag("metric", metric)
                .tag("le", le)
                .register(meterRegistry);
          }
          Gauge.builder(METRIC_TOTAL_TABLES, g.totalTables, AtomicLong::get)
              .tag("cluster", cluster)
              .tag("scope", scope)
              .tag("metric", metric)
              .register(meterRegistry);
          Gauge.builder(METRIC_BROKEN_TABLES, g.brokenTables, AtomicLong::get)
              .tag("cluster", cluster)
              .tag("scope", scope)
              .tag("metric", metric)
              .register(meterRegistry);
        } else if (spec.getComparator() != Comparator.NONE) {
          Gauge.builder(METRIC_GOOD_TABLES, g.goodTables, AtomicLong::get)
              .tag("cluster", cluster)
              .tag("scope", scope)
              .tag("metric", metric)
              .register(meterRegistry);
          Gauge.builder(METRIC_BAD_TABLES, g.badTables, AtomicLong::get)
              .tag("cluster", cluster)
              .tag("scope", scope)
              .tag("metric", metric)
              .register(meterRegistry);
        }
        Gauge.builder(METRIC_STALE_TABLES, g.staleTables, AtomicLong::get)
            .tag("cluster", cluster)
            .tag("scope", scope)
            .tag("metric", metric)
            .register(meterRegistry);
        Gauge.builder(METRIC_VALUE_SUM, g.valueSum, AtomicReference::get)
            .tag("cluster", cluster)
            .tag("scope", scope)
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
        SpecGauges g = bound.gauges;
        if (spec.getComparator() == Comparator.AGE_BUCKETS) {
          double nowMs = (double) now.toEpochMilli();
          AgeBucketSummary s =
              observationsRepository.summarizeAgeBuckets(
                  spec.getScope(),
                  spec.getMetric(),
                  freshnessCutoff,
                  nowMs,
                  nowMs - Duration.ofHours(1).toMillis(),
                  nowMs - Duration.ofHours(6).toMillis(),
                  nowMs - Duration.ofHours(12).toMillis(),
                  nowMs - Duration.ofHours(24).toMillis(),
                  nowMs - Duration.ofHours(48).toMillis(),
                  nowMs - Duration.ofHours(72).toMillis(),
                  nowMs - Duration.ofDays(7).toMillis(),
                  nowMs - Duration.ofDays(14).toMillis());
          g.totalTables.set(s != null ? s.getTotalCount() : 0L);
          g.staleTables.set(s != null ? s.getStaleCount() : 0L);
          g.brokenTables.set(s != null ? s.getBrokenCount() : 0L);
          g.ageBuckets.get("0").set(s != null ? s.getLe0Count() : 0L);
          g.ageBuckets.get("1h").set(s != null ? s.getLe1hCount() : 0L);
          g.ageBuckets.get("6h").set(s != null ? s.getLe6hCount() : 0L);
          g.ageBuckets.get("12h").set(s != null ? s.getLe12hCount() : 0L);
          g.ageBuckets.get("24h").set(s != null ? s.getLe24hCount() : 0L);
          g.ageBuckets.get("48h").set(s != null ? s.getLe48hCount() : 0L);
          g.ageBuckets.get("72h").set(s != null ? s.getLe72hCount() : 0L);
          g.ageBuckets.get("7d").set(s != null ? s.getLe7dCount() : 0L);
          g.ageBuckets.get("14d").set(s != null ? s.getLe14dCount() : 0L);
          g.valueSum.set(s != null ? s.getFreshSum() : 0.0);
        } else {
          MetricSummary summary = queryNumericSpec(spec, freshnessCutoff);
          g.goodTables.set(summary != null ? summary.getGoodCount() : 0L);
          g.badTables.set(summary != null ? summary.getBadCount() : 0L);
          g.staleTables.set(summary != null ? summary.getStaleCount() : 0L);
          g.valueSum.set(summary != null ? summary.getFreshSum() : 0.0);
        }
      } catch (RuntimeException e) {
        anyFailure = true;
        failureCounter.increment();
        log.warn(
            "Failed to export observation metrics for scope={} metric={}",
            spec.getScope(),
            spec.getMetric(),
            e);
      }
    }
    if (!anyFailure) {
      lastRunEpochSeconds.set(now.getEpochSecond());
    }
  }

  private MetricSummary queryNumericSpec(ObservationMetricSpec spec, Instant freshnessCutoff) {
    Double threshold = properties.resolveThreshold(spec);
    if (spec.getComparator() == Comparator.LTE && threshold != null) {
      return observationsRepository.summarizeLte(
          spec.getScope(), spec.getMetric(), freshnessCutoff, threshold);
    }
    if (spec.getComparator() == Comparator.GTE && threshold != null) {
      return observationsRepository.summarizeGte(
          spec.getScope(), spec.getMetric(), freshnessCutoff, threshold);
    }
    return observationsRepository.summarizeAggregate(
        spec.getScope(), spec.getMetric(), freshnessCutoff);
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
    final Map<String, AtomicLong> ageBuckets = new LinkedHashMap<>();
    final AtomicLong totalTables = new AtomicLong(0L);
    final AtomicLong brokenTables = new AtomicLong(0L);
    final AtomicLong goodTables = new AtomicLong(0L);
    final AtomicLong badTables = new AtomicLong(0L);
    final AtomicLong staleTables = new AtomicLong(0L);
    final AtomicReference<Double> valueSum = new AtomicReference<>(0.0);
  }
}
