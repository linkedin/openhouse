package com.linkedin.openhouse.optimizer.metrics;

import com.linkedin.openhouse.optimizer.metrics.TableMetricSpec.Mode;
import com.linkedin.openhouse.optimizer.repository.TableMetricsRepository;
import com.linkedin.openhouse.optimizer.repository.TableMetricsRepository.AgeBucketSummary;
import com.linkedin.openhouse.optimizer.repository.TableMetricsRepository.SumSummary;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tags;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Collections;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.ToLongFunction;
import java.util.stream.Collectors;
import lombok.NonNull;
import lombok.extern.slf4j.Slf4j;

/**
 * Periodic Micrometer exporter for table-maintenance SLO gauges.
 *
 * <p>Consumes code-registered {@link TableMetricSpec} beans, runs one index-only aggregate query
 * per spec over {@code idx_table_metrics_export}, and publishes low-cardinality gauges dimensioned
 * only by {@code (cluster, source, metric)} — never {@code table_uuid}.
 *
 * <p>For {@link Mode#AGE_BUCKETS} specs, {@code optimizer.metrics.compliant.tables} and {@code
 * optimizer.metrics.observed.tables} carry a {@code le} tag ({@code 1h, 3h, 6h, 12h, 24h, 48h, 72h,
 * 7d, 14d}). Both are strictly <strong>cumulative</strong>, so dashboards and SLO queries select a
 * single {@code le} window rather than summing across {@code le}. Compliance SLO is {@code
 * compliant.tables{le=W} / total.tables}, and freshness SLO is {@code observed.tables{le=W} /
 * total.tables} ({@code stale(W) = total - observed{le=W}}).
 *
 * <p>Each series initializes its gauges to {@link Double#NaN} until its first successful query so
 * an unmeasured or failing series is never indistinguishable from a valid zero count/sum.
 */
@Slf4j
public class TableMetricsExporter {

  static final String METRIC_COMPLIANT_TABLES = "optimizer.metrics.compliant.tables";
  static final String METRIC_OBSERVED_TABLES = "optimizer.metrics.observed.tables";
  static final String METRIC_TOTAL_TABLES = "optimizer.metrics.total.tables";
  static final String METRIC_BROKEN_TABLES = "optimizer.metrics.broken.tables";
  static final String METRIC_VALUE_SUM = "optimizer.metrics.value.sum";
  static final String METRIC_EXPORTER_RUNS = "optimizer.metrics.exporter.runs";
  static final String OUTCOME_SUCCESS = "success";
  static final String OUTCOME_FAILURE = "failure";

  private enum AgeBucket {
    LE_1H(
        "1h",
        Duration.ofHours(1),
        AgeBucketSummary::getFreshLe1hCount,
        AgeBucketSummary::getDueLe1hCount),
    LE_3H(
        "3h",
        Duration.ofHours(3),
        AgeBucketSummary::getFreshLe3hCount,
        AgeBucketSummary::getDueLe3hCount),
    LE_6H(
        "6h",
        Duration.ofHours(6),
        AgeBucketSummary::getFreshLe6hCount,
        AgeBucketSummary::getDueLe6hCount),
    LE_12H(
        "12h",
        Duration.ofHours(12),
        AgeBucketSummary::getFreshLe12hCount,
        AgeBucketSummary::getDueLe12hCount),
    LE_24H(
        "24h",
        Duration.ofHours(24),
        AgeBucketSummary::getFreshLe24hCount,
        AgeBucketSummary::getDueLe24hCount),
    LE_48H(
        "48h",
        Duration.ofHours(48),
        AgeBucketSummary::getFreshLe48hCount,
        AgeBucketSummary::getDueLe48hCount),
    LE_72H(
        "72h",
        Duration.ofHours(72),
        AgeBucketSummary::getFreshLe72hCount,
        AgeBucketSummary::getDueLe72hCount),
    LE_7D(
        "7d",
        Duration.ofDays(7),
        AgeBucketSummary::getFreshLe7dCount,
        AgeBucketSummary::getDueLe7dCount),
    LE_14D(
        "14d",
        Duration.ofDays(14),
        AgeBucketSummary::getFreshLe14dCount,
        AgeBucketSummary::getDueLe14dCount);

    final String label;
    final Duration window;
    final ToLongFunction<AgeBucketSummary> observed;
    final ToLongFunction<AgeBucketSummary> compliant;

    AgeBucket(
        String label,
        Duration window,
        ToLongFunction<AgeBucketSummary> observed,
        ToLongFunction<AgeBucketSummary> compliant) {
      this.label = label;
      this.window = window;
      this.observed = observed;
      this.compliant = compliant;
    }

    Instant cutoff(Instant now) {
      return now.minus(window);
    }
  }

  private final TableMetricsRepository metricsRepository;
  private final Clock clock;
  private final List<BoundSpec> boundSpecs;
  private final Counter successRuns;
  private final Counter failureRuns;

  public TableMetricsExporter(
      TableMetricsRepository metricsRepository,
      List<TableMetricSpec> specs,
      MeterRegistry meterRegistry,
      @NonNull String clusterName) {
    this(metricsRepository, specs, meterRegistry, clusterName, Clock.systemUTC());
  }

  TableMetricsExporter(
      TableMetricsRepository metricsRepository,
      List<TableMetricSpec> specs,
      MeterRegistry meterRegistry,
      @NonNull String clusterName,
      Clock clock) {
    this.metricsRepository = metricsRepository;
    this.clock = clock;

    this.boundSpecs =
        specs == null
            ? Collections.emptyList()
            : specs.stream()
                .map(spec -> registerSpec(spec, clusterName, meterRegistry))
                .collect(Collectors.toUnmodifiableList());
    this.successRuns =
        Counter.builder(METRIC_EXPORTER_RUNS)
            .tag("cluster", clusterName)
            .tag("outcome", OUTCOME_SUCCESS)
            .register(meterRegistry);
    this.failureRuns =
        Counter.builder(METRIC_EXPORTER_RUNS)
            .tag("cluster", clusterName)
            .tag("outcome", OUTCOME_FAILURE)
            .register(meterRegistry);
  }

  private static AtomicReference<Double> registerGauge(
      MeterRegistry registry, String name, Tags tags) {
    AtomicReference<Double> ref = new AtomicReference<>(Double.NaN);
    Gauge.builder(name, ref, AtomicReference::get).tags(tags).register(registry);
    return ref;
  }

  private static BoundSpec registerSpec(
      TableMetricSpec spec, String cluster, MeterRegistry registry) {
    Tags tags = Tags.of("cluster", cluster, "source", spec.getSource(), "metric", spec.getMetric());
    SpecGauges gauges = new SpecGauges(registerGauge(registry, METRIC_TOTAL_TABLES, tags));
    if (spec.getMode() == Mode.AGE_BUCKETS) {
      for (AgeBucket bucket : AgeBucket.values()) {
        Tags leTags = tags.and("le", bucket.label);
        gauges.compliant.put(bucket, registerGauge(registry, METRIC_COMPLIANT_TABLES, leTags));
        gauges.observed.put(bucket, registerGauge(registry, METRIC_OBSERVED_TABLES, leTags));
      }
      gauges.broken = registerGauge(registry, METRIC_BROKEN_TABLES, tags);
    } else {
      gauges.valueSum = registerGauge(registry, METRIC_VALUE_SUM, tags);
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
          AgeBucketSummary summary = queryAgeBuckets(spec, now);
          gauges.total.set((double) summary.getTotalCount());
          gauges.broken.set((double) summary.getBrokenCount());
          for (AgeBucket bucket : AgeBucket.values()) {
            gauges.observed.get(bucket).set((double) bucket.observed.applyAsLong(summary));
            gauges.compliant.get(bucket).set((double) bucket.compliant.applyAsLong(summary));
          }
        } else {
          SumSummary summary = metricsRepository.summarizeSum(spec.getSource(), spec.getMetric());
          gauges.total.set((double) summary.getTotalCount());
          gauges.valueSum.set(summary.getValueSum());
        }
      } catch (RuntimeException e) {
        anyFailure = true;
        log.warn(
            "Failed to export metrics for source={} metric={}",
            spec.getSource(),
            spec.getMetric(),
            e);
      }
    }
    if (anyFailure) {
      failureRuns.increment();
    } else {
      successRuns.increment();
    }
  }

  private AgeBucketSummary queryAgeBuckets(TableMetricSpec spec, Instant now) {
    Instant t1h = AgeBucket.LE_1H.cutoff(now);
    Instant t3h = AgeBucket.LE_3H.cutoff(now);
    Instant t6h = AgeBucket.LE_6H.cutoff(now);
    Instant t12h = AgeBucket.LE_12H.cutoff(now);
    Instant t24h = AgeBucket.LE_24H.cutoff(now);
    Instant t48h = AgeBucket.LE_48H.cutoff(now);
    Instant t72h = AgeBucket.LE_72H.cutoff(now);
    Instant t7d = AgeBucket.LE_7D.cutoff(now);
    Instant t14d = AgeBucket.LE_14D.cutoff(now);
    return metricsRepository.summarizeAgeBuckets(
        spec.getSource(),
        spec.getMetric(),
        t1h,
        t3h,
        t6h,
        t12h,
        t24h,
        t48h,
        t72h,
        t7d,
        t14d,
        (double) t1h.toEpochMilli(),
        (double) t3h.toEpochMilli(),
        (double) t6h.toEpochMilli(),
        (double) t12h.toEpochMilli(),
        (double) t24h.toEpochMilli(),
        (double) t48h.toEpochMilli(),
        (double) t72h.toEpochMilli(),
        (double) t7d.toEpochMilli(),
        (double) t14d.toEpochMilli());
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
    final AtomicReference<Double> total;
    final Map<AgeBucket, AtomicReference<Double>> compliant = new EnumMap<>(AgeBucket.class);
    final Map<AgeBucket, AtomicReference<Double>> observed = new EnumMap<>(AgeBucket.class);
    AtomicReference<Double> broken;
    AtomicReference<Double> valueSum;

    SpecGauges(AtomicReference<Double> total) {
      this.total = total;
    }
  }
}
