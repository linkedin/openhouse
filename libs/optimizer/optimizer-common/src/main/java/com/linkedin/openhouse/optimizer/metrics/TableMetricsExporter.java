package com.linkedin.openhouse.optimizer.metrics;

import com.linkedin.openhouse.optimizer.metrics.TableMetricSpec.Comparator;
import com.linkedin.openhouse.optimizer.repository.TableMetricsRepository;
import com.linkedin.openhouse.optimizer.repository.TableMetricsRepository.AgeBucketSummary;
import com.linkedin.openhouse.optimizer.repository.TableMetricsRepository.MetricSummary;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import lombok.extern.slf4j.Slf4j;

/**
 * Periodic Micrometer exporter for table-maintenance SLO gauges.
 *
 * <p>Consumes code-registered {@link TableMetricSpec} beans and resolves any runtime numeric
 * threshold overrides from {@link TableMetricsProperties}. Runs one index-only aggregate query per
 * spec over {@code idx_table_metrics_export} and publishes low-cardinality gauges dimensioned only
 * by {@code (cluster, source, metric)} — never {@code table_uuid}.
 *
 * <p>For {@link Comparator#AGE_BUCKETS} specs, {@code optimizer.metrics.due.within.tables} carries
 * a {@code le} tag ({@code 0, 1h, 6h, 12h, 24h, 48h, 72h, 7d, 14d}). These buckets are
 * <strong>cumulative</strong> (each bucket counts all fresh tables due within {@code <= le}), so
 * dashboards must select a single {@code le} budget rather than summing across {@code le}.
 *
 * <p>Each series initializes its gauges to {@link Double#NaN} until its first successful query so
 * an unmeasured or failing series is never indistinguishable from a valid zero count/sum.
 */
@Slf4j
public class TableMetricsExporter {

  static final String METRIC_DUE_WITHIN_TABLES = "optimizer.metrics.due.within.tables";
  static final String METRIC_TOTAL_TABLES = "optimizer.metrics.total.tables";
  static final String METRIC_BROKEN_TABLES = "optimizer.metrics.broken.tables";
  static final String METRIC_GOOD_TABLES = "optimizer.metrics.good.tables";
  static final String METRIC_BAD_TABLES = "optimizer.metrics.bad.tables";
  static final String METRIC_STALE_TABLES = "optimizer.metrics.stale.tables";
  static final String METRIC_VALUE_SUM = "optimizer.metrics.value.sum";
  static final String METRIC_LAST_RUN_EPOCH = "optimizer.metrics.exporter.last.run.epoch.seconds";
  static final String METRIC_EXPORT_FAILURES = "optimizer.metrics.exporter.failures";

  static final List<String> AGE_BUCKET_LABELS =
      List.of("0", "1h", "6h", "12h", "24h", "48h", "72h", "7d", "14d");
  private final TableMetricsRepository metricsRepository;
  private final TableMetricsProperties properties;
  private final Clock clock;
  private final List<BoundSpec> boundSpecs;
  private final AtomicLong lastRunEpochSeconds = new AtomicLong(0L);
  private final Counter failureCounter;

  public TableMetricsExporter(
      TableMetricsRepository metricsRepository,
      TableMetricsProperties properties,
      List<TableMetricSpec> specs,
      MeterRegistry meterRegistry,
      String clusterName) {
    this(metricsRepository, properties, specs, meterRegistry, clusterName, Clock.systemUTC());
  }

  TableMetricsExporter(
      TableMetricsRepository metricsRepository,
      TableMetricsProperties properties,
      List<TableMetricSpec> specs,
      MeterRegistry meterRegistry,
      String clusterName,
      Clock clock) {
    this.metricsRepository = metricsRepository;
    this.properties = properties;
    this.clock = clock;

    String cluster = clusterName != null ? clusterName : "unknown";
    this.boundSpecs =
        specs == null
            ? Collections.emptyList()
            : specs.stream()
                .map(spec -> registerSpec(spec, cluster, meterRegistry))
                .collect(Collectors.toUnmodifiableList());
    Gauge.builder(METRIC_LAST_RUN_EPOCH, lastRunEpochSeconds, AtomicLong::get)
        .tag("cluster", cluster)
        .register(meterRegistry);
    this.failureCounter =
        Counter.builder(METRIC_EXPORT_FAILURES).tag("cluster", cluster).register(meterRegistry);
  }

  private static BoundSpec registerSpec(
      TableMetricSpec spec, String cluster, MeterRegistry meterRegistry) {
    SpecGauges gauges = new SpecGauges();
    String source = spec.getSource();
    String metric = spec.getMetric();
    if (spec.getComparator() == Comparator.AGE_BUCKETS) {
      for (String le : AGE_BUCKET_LABELS) {
        AtomicReference<Double> bucket = new AtomicReference<>(Double.NaN);
        gauges.ageBuckets.put(le, bucket);
        Gauge.builder(METRIC_DUE_WITHIN_TABLES, bucket, AtomicReference::get)
            .tag("cluster", cluster)
            .tag("source", source)
            .tag("metric", metric)
            .tag("le", le)
            .register(meterRegistry);
      }
      Gauge.builder(METRIC_TOTAL_TABLES, gauges.totalTables, AtomicReference::get)
          .tag("cluster", cluster)
          .tag("source", source)
          .tag("metric", metric)
          .register(meterRegistry);
      Gauge.builder(METRIC_BROKEN_TABLES, gauges.brokenTables, AtomicReference::get)
          .tag("cluster", cluster)
          .tag("source", source)
          .tag("metric", metric)
          .register(meterRegistry);
    } else if (spec.getComparator() != Comparator.NONE) {
      Gauge.builder(METRIC_GOOD_TABLES, gauges.goodTables, AtomicReference::get)
          .tag("cluster", cluster)
          .tag("source", source)
          .tag("metric", metric)
          .register(meterRegistry);
      Gauge.builder(METRIC_BAD_TABLES, gauges.badTables, AtomicReference::get)
          .tag("cluster", cluster)
          .tag("source", source)
          .tag("metric", metric)
          .register(meterRegistry);
    }
    Gauge.builder(METRIC_STALE_TABLES, gauges.staleTables, AtomicReference::get)
        .tag("cluster", cluster)
        .tag("source", source)
        .tag("metric", metric)
        .register(meterRegistry);
    Gauge.builder(METRIC_VALUE_SUM, gauges.valueSum, AtomicReference::get)
        .tag("cluster", cluster)
        .tag("source", source)
        .tag("metric", metric)
        .register(meterRegistry);
    return new BoundSpec(spec, gauges);
  }

  /** Refresh all gauges from {@code table_metrics}. Exceptions are caught and counted. */
  public void exportOnce() {
    Instant now = clock.instant();
    boolean anyFailure = false;
    for (BoundSpec bound : boundSpecs) {
      TableMetricSpec spec = bound.spec;
      try {
        Instant freshnessCutoff = now.minusMillis(properties.resolveFreshnessWindowMs(spec));
        SpecGauges gauges = bound.gauges;
        if (spec.getComparator() == Comparator.AGE_BUCKETS) {
          double nowMs = (double) now.toEpochMilli();
          AgeBucketSummary summary =
              metricsRepository.summarizeAgeBuckets(
                  spec.getSource(),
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
          gauges.totalTables.set((double) summary.getTotalCount());
          gauges.staleTables.set((double) summary.getStaleCount());
          gauges.brokenTables.set((double) summary.getBrokenCount());
          gauges.ageBuckets.get("0").set((double) summary.getLe0Count());
          gauges.ageBuckets.get("1h").set((double) summary.getLe1hCount());
          gauges.ageBuckets.get("6h").set((double) summary.getLe6hCount());
          gauges.ageBuckets.get("12h").set((double) summary.getLe12hCount());
          gauges.ageBuckets.get("24h").set((double) summary.getLe24hCount());
          gauges.ageBuckets.get("48h").set((double) summary.getLe48hCount());
          gauges.ageBuckets.get("72h").set((double) summary.getLe72hCount());
          gauges.ageBuckets.get("7d").set((double) summary.getLe7dCount());
          gauges.ageBuckets.get("14d").set((double) summary.getLe14dCount());
          gauges.valueSum.set(summary.getFreshSum());
        } else {
          MetricSummary summary = queryNumericSpec(spec, freshnessCutoff);
          gauges.goodTables.set((double) summary.getGoodCount());
          gauges.badTables.set((double) summary.getBadCount());
          gauges.staleTables.set((double) summary.getStaleCount());
          gauges.valueSum.set(summary.getFreshSum());
        }
      } catch (RuntimeException e) {
        anyFailure = true;
        failureCounter.increment();
        log.warn(
            "Failed to export metrics for source={} metric={}",
            spec.getSource(),
            spec.getMetric(),
            e);
      }
    }
    if (!anyFailure) {
      lastRunEpochSeconds.set(now.getEpochSecond());
    }
  }

  private MetricSummary queryNumericSpec(TableMetricSpec spec, Instant freshnessCutoff) {
    Optional<Double> threshold = properties.resolveThreshold(spec);
    if (spec.getComparator() == Comparator.LTE && threshold.isPresent()) {
      return metricsRepository.summarizeLte(
          spec.getSource(), spec.getMetric(), freshnessCutoff, threshold.get());
    }
    if (spec.getComparator() == Comparator.GTE && threshold.isPresent()) {
      return metricsRepository.summarizeGte(
          spec.getSource(), spec.getMetric(), freshnessCutoff, threshold.get());
    }
    return metricsRepository.summarizeAggregate(
        spec.getSource(), spec.getMetric(), freshnessCutoff);
  }

  private static final class BoundSpec {
    final TableMetricSpec spec;
    final SpecGauges gauges;

    BoundSpec(TableMetricSpec spec, SpecGauges gauges) {
      this.spec = spec;
      this.gauges = gauges;
    }
  }

  private static final class SpecGauges {
    final Map<String, AtomicReference<Double>> ageBuckets = new LinkedHashMap<>();
    final AtomicReference<Double> totalTables = new AtomicReference<>(Double.NaN);
    final AtomicReference<Double> brokenTables = new AtomicReference<>(Double.NaN);
    final AtomicReference<Double> goodTables = new AtomicReference<>(Double.NaN);
    final AtomicReference<Double> badTables = new AtomicReference<>(Double.NaN);
    final AtomicReference<Double> staleTables = new AtomicReference<>(Double.NaN);
    final AtomicReference<Double> valueSum = new AtomicReference<>(Double.NaN);
  }
}
