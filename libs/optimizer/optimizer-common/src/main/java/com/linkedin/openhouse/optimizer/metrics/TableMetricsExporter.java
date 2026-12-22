package com.linkedin.openhouse.optimizer.metrics;

import com.linkedin.openhouse.optimizer.metrics.TableMetricSpec.Mode;
import com.linkedin.openhouse.optimizer.repository.TableMetricsRepository;
import com.linkedin.openhouse.optimizer.repository.TableMetricsRepository.AgeBucketSummary;
import com.linkedin.openhouse.optimizer.repository.TableMetricsRepository.SumSummary;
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
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import lombok.extern.slf4j.Slf4j;

/**
 * Periodic Micrometer exporter for table-maintenance SLO gauges.
 *
 * <p>Consumes code-registered {@link TableMetricSpec} beans, runs one index-only aggregate query
 * per spec over {@code idx_table_metrics_export}, and publishes low-cardinality gauges dimensioned
 * only by {@code (cluster, source, metric)} — never {@code table_uuid}.
 *
 * <p>For {@link Mode#AGE_BUCKETS} specs, {@code optimizer.metrics.due.within.tables} and {@code
 * optimizer.metrics.fresh.within.tables} carry a {@code le} tag ({@code 1h, 6h, 12h, 24h, 48h, 72h,
 * 7d, 14d}). Both are strictly <strong>cumulative</strong>, so dashboards and SLO queries select a
 * single {@code le} window rather than summing across {@code le}. Both compliance deadlines and
 * freshness windows ({@code stale(W) = total - fresh_within{le=W}}) are evaluated at query time.
 *
 * <p>Each series initializes its gauges to {@link Double#NaN} until its first successful query so
 * an unmeasured or failing series is never indistinguishable from a valid zero count/sum.
 */
@Slf4j
public class TableMetricsExporter {

  static final String METRIC_DUE_WITHIN_TABLES = "optimizer.metrics.due.within.tables";
  static final String METRIC_FRESH_WITHIN_TABLES = "optimizer.metrics.fresh.within.tables";
  static final String METRIC_TOTAL_TABLES = "optimizer.metrics.total.tables";
  static final String METRIC_BROKEN_TABLES = "optimizer.metrics.broken.tables";
  static final String METRIC_VALUE_SUM = "optimizer.metrics.value.sum";
  static final String METRIC_LAST_RUN_EPOCH = "optimizer.metrics.exporter.last.run.epoch.seconds";
  static final String METRIC_EXPORT_FAILURES = "optimizer.metrics.exporter.failures";

  static final List<String> AGE_BUCKET_LABELS =
      List.of("1h", "6h", "12h", "24h", "48h", "72h", "7d", "14d");

  private final TableMetricsRepository metricsRepository;
  private final Clock clock;
  private final List<BoundSpec> boundSpecs;
  private final AtomicLong lastRunEpochSeconds = new AtomicLong(0L);
  private final Counter failureCounter;

  public TableMetricsExporter(
      TableMetricsRepository metricsRepository,
      List<TableMetricSpec> specs,
      MeterRegistry meterRegistry,
      String clusterName) {
    this(metricsRepository, specs, meterRegistry, clusterName, Clock.systemUTC());
  }

  TableMetricsExporter(
      TableMetricsRepository metricsRepository,
      List<TableMetricSpec> specs,
      MeterRegistry meterRegistry,
      String clusterName,
      Clock clock) {
    this.metricsRepository = metricsRepository;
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
    Gauge.builder(METRIC_TOTAL_TABLES, gauges.totalTables, AtomicReference::get)
        .tag("cluster", cluster)
        .tag("source", source)
        .tag("metric", metric)
        .register(meterRegistry);
    if (spec.getMode() == Mode.AGE_BUCKETS) {
      for (String le : AGE_BUCKET_LABELS) {
        AtomicReference<Double> dueBucket = new AtomicReference<>(Double.NaN);
        gauges.dueBuckets.put(le, dueBucket);
        Gauge.builder(METRIC_DUE_WITHIN_TABLES, dueBucket, AtomicReference::get)
            .tag("cluster", cluster)
            .tag("source", source)
            .tag("metric", metric)
            .tag("le", le)
            .register(meterRegistry);

        AtomicReference<Double> freshBucket = new AtomicReference<>(Double.NaN);
        gauges.freshBuckets.put(le, freshBucket);
        Gauge.builder(METRIC_FRESH_WITHIN_TABLES, freshBucket, AtomicReference::get)
            .tag("cluster", cluster)
            .tag("source", source)
            .tag("metric", metric)
            .tag("le", le)
            .register(meterRegistry);
      }
      Gauge.builder(METRIC_BROKEN_TABLES, gauges.brokenTables, AtomicReference::get)
          .tag("cluster", cluster)
          .tag("source", source)
          .tag("metric", metric)
          .register(meterRegistry);
    } else {
      Gauge.builder(METRIC_VALUE_SUM, gauges.valueSum, AtomicReference::get)
          .tag("cluster", cluster)
          .tag("source", source)
          .tag("metric", metric)
          .register(meterRegistry);
    }
    return new BoundSpec(spec, gauges);
  }

  /** Refresh all gauges from {@code table_metrics}. Exceptions are caught and counted. */
  public void exportOnce() {
    Instant now = clock.instant();
    boolean anyFailure = false;
    for (BoundSpec bound : boundSpecs) {
      TableMetricSpec spec = bound.spec;
      try {
        SpecGauges gauges = bound.gauges;
        if (spec.getMode() == Mode.AGE_BUCKETS) {
          Instant t1h = now.minus(Duration.ofHours(1));
          Instant t6h = now.minus(Duration.ofHours(6));
          Instant t12h = now.minus(Duration.ofHours(12));
          Instant t24h = now.minus(Duration.ofHours(24));
          Instant t48h = now.minus(Duration.ofHours(48));
          Instant t72h = now.minus(Duration.ofHours(72));
          Instant t7d = now.minus(Duration.ofDays(7));
          Instant t14d = now.minus(Duration.ofDays(14));
          AgeBucketSummary summary =
              metricsRepository.summarizeAgeBuckets(
                  spec.getSource(),
                  spec.getMetric(),
                  t1h,
                  t6h,
                  t12h,
                  t24h,
                  t48h,
                  t72h,
                  t7d,
                  t14d,
                  (double) t1h.toEpochMilli(),
                  (double) t6h.toEpochMilli(),
                  (double) t12h.toEpochMilli(),
                  (double) t24h.toEpochMilli(),
                  (double) t48h.toEpochMilli(),
                  (double) t72h.toEpochMilli(),
                  (double) t7d.toEpochMilli(),
                  (double) t14d.toEpochMilli());
          gauges.totalTables.set((double) summary.getTotalCount());
          gauges.brokenTables.set((double) summary.getBrokenCount());
          gauges.freshBuckets.get("1h").set((double) summary.getFreshLe1hCount());
          gauges.freshBuckets.get("6h").set((double) summary.getFreshLe6hCount());
          gauges.freshBuckets.get("12h").set((double) summary.getFreshLe12hCount());
          gauges.freshBuckets.get("24h").set((double) summary.getFreshLe24hCount());
          gauges.freshBuckets.get("48h").set((double) summary.getFreshLe48hCount());
          gauges.freshBuckets.get("72h").set((double) summary.getFreshLe72hCount());
          gauges.freshBuckets.get("7d").set((double) summary.getFreshLe7dCount());
          gauges.freshBuckets.get("14d").set((double) summary.getFreshLe14dCount());
          gauges.dueBuckets.get("1h").set((double) summary.getDueLe1hCount());
          gauges.dueBuckets.get("6h").set((double) summary.getDueLe6hCount());
          gauges.dueBuckets.get("12h").set((double) summary.getDueLe12hCount());
          gauges.dueBuckets.get("24h").set((double) summary.getDueLe24hCount());
          gauges.dueBuckets.get("48h").set((double) summary.getDueLe48hCount());
          gauges.dueBuckets.get("72h").set((double) summary.getDueLe72hCount());
          gauges.dueBuckets.get("7d").set((double) summary.getDueLe7dCount());
          gauges.dueBuckets.get("14d").set((double) summary.getDueLe14dCount());
        } else {
          SumSummary summary = metricsRepository.summarizeSum(spec.getSource(), spec.getMetric());
          gauges.totalTables.set((double) summary.getTotalCount());
          gauges.valueSum.set(summary.getValueSum());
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

  private static final class BoundSpec {
    final TableMetricSpec spec;
    final SpecGauges gauges;

    BoundSpec(TableMetricSpec spec, SpecGauges gauges) {
      this.spec = spec;
      this.gauges = gauges;
    }
  }

  private static final class SpecGauges {
    final Map<String, AtomicReference<Double>> dueBuckets = new LinkedHashMap<>();
    final Map<String, AtomicReference<Double>> freshBuckets = new LinkedHashMap<>();
    final AtomicReference<Double> totalTables = new AtomicReference<>(Double.NaN);
    final AtomicReference<Double> brokenTables = new AtomicReference<>(Double.NaN);
    final AtomicReference<Double> valueSum = new AtomicReference<>(Double.NaN);
  }
}
