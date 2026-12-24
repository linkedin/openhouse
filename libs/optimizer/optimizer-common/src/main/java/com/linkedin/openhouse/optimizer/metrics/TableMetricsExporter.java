package com.linkedin.openhouse.optimizer.metrics;

import com.linkedin.openhouse.optimizer.metrics.TableMetricSpec.Mode;
import com.linkedin.openhouse.optimizer.repository.TableMetricsRepository;
import com.linkedin.openhouse.optimizer.repository.TableMetricsRepository.SumSummary;
import com.linkedin.openhouse.optimizer.repository.TableMetricsRepositoryCustom.AgeBucketSummary;
import com.linkedin.openhouse.optimizer.repository.TableMetricsRepositoryCustom.BucketCount;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tags;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import lombok.NonNull;
import lombok.extern.slf4j.Slf4j;

/**
 * Periodic Micrometer exporter for table-maintenance SLO gauges.
 *
 * <p>Runs one aggregate query per {@link TableMetricSpec}, designed for the covering index {@code
 * idx_table_metrics_export}. Gauges are grouped by {@code (cluster, source, metric)}, never by
 * {@code table_uuid}.
 *
 * <p>For {@link Mode#AGE_BUCKETS} specs, {@code optimizer.metrics.compliant.tables} and {@code
 * optimizer.metrics.observed.tables} carry a {@code le} tag ({@code 1h, 3h, 6h, 12h, 24h, 48h, 72h,
 * 7d, 14d}). Both are strictly <strong>cumulative</strong>, so dashboards and SLO queries select a
 * single {@code le} window rather than summing across {@code le}. Compliance SLO is {@code
 * compliant.tables{le=W} / total.tables}, and freshness SLO is {@code observed.tables{le=W} /
 * total.tables} ({@code stale(W) = total - observed{le=W}}).
 *
 * <p>Each series initializes its gauges to {@link Double#NaN} until its first successful query so
 * an unmeasured or failing series is never indistinguishable from a valid zero count/sum. After a
 * later failure a series keeps its last successful value while other series keep updating; {@code
 * optimizer.metrics.exporter.runs{outcome=failure}} counts ticks where any series failed.
 *
 * <p>Replicas sharing a database report the same fleet. Use {@code max} across reporting replicas
 * per {@code (cluster, source, metric[, le])}, not {@code sum}.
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
    LE_1H("1h", Duration.ofHours(1)),
    LE_3H("3h", Duration.ofHours(3)),
    LE_6H("6h", Duration.ofHours(6)),
    LE_12H("12h", Duration.ofHours(12)),
    LE_24H("24h", Duration.ofHours(24)),
    LE_48H("48h", Duration.ofHours(48)),
    LE_72H("72h", Duration.ofHours(72)),
    LE_7D("7d", Duration.ofDays(7)),
    LE_14D("14d", Duration.ofDays(14));

    final String label;
    final Duration window;

    AgeBucket(String label, Duration window) {
      this.label = label;
      this.window = window;
    }
  }

  private static final List<Duration> BUCKET_WINDOWS =
      Arrays.stream(AgeBucket.values()).map(b -> b.window).collect(Collectors.toUnmodifiableList());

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
      try {
        exportSpec(bound, now);
      } catch (RuntimeException e) {
        anyFailure = true;
        log.warn(
            "Failed to export metrics for source={} metric={}",
            bound.spec.getSource(),
            bound.spec.getMetric(),
            e);
      }
    }
    if (anyFailure) {
      failureRuns.increment();
    } else {
      successRuns.increment();
    }
  }

  private void exportSpec(BoundSpec bound, Instant now) {
    TableMetricSpec spec = bound.spec;
    SpecGauges gauges = bound.gauges;
    if (spec.getMode() == Mode.AGE_BUCKETS) {
      AgeBucketSummary summary =
          metricsRepository.summarizeAgeBuckets(
              spec.getSource(), spec.getMetric(), now, BUCKET_WINDOWS);
      gauges.total.set((double) summary.getTotalCount());
      gauges.broken.set((double) summary.getBrokenCount());
      for (AgeBucket bucket : AgeBucket.values()) {
        BucketCount counts = summary.getByWindow().get(bucket.window);
        gauges.observed.get(bucket).set((double) counts.getObserved());
        gauges.compliant.get(bucket).set((double) counts.getCompliant());
      }
    } else {
      SumSummary summary = metricsRepository.summarizeSum(spec.getSource(), spec.getMetric());
      gauges.total.set((double) summary.getTotalCount());
      gauges.valueSum.set(summary.getValueSum());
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
