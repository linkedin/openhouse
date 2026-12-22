package com.linkedin.openhouse.optimizer.metrics;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyDouble;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.linkedin.openhouse.optimizer.db.OperationType;
import com.linkedin.openhouse.optimizer.db.TableMetricsRow;
import com.linkedin.openhouse.optimizer.metrics.TableMetricsProperties.ThresholdOverride;
import com.linkedin.openhouse.optimizer.repository.TableMetricsRepository;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.TestPropertySource;
import org.springframework.transaction.annotation.Transactional;

@SpringBootTest
@TestPropertySource(locations = "classpath:optimizer-mysql-testcontainers.properties")
@Transactional
class TableMetricsExporterTest {

  private static final Instant NOW = Instant.parse("2026-12-08T12:00:00Z");

  @Autowired TableMetricsRepository repository;
  @Autowired List<TableMetricSpec> defaultSpecs;

  @Test
  void exportOnce_evaluatesAgeBucketsNoneAndCustomGteSpecsGenerically() {
    TableMetricsProperties properties = new TableMetricsProperties();

    // Register a non-job source measurement in code as an TableMetricSpec (GTE >= 0.80).
    List<TableMetricSpec> specs = new ArrayList<>(defaultSpecs);
    specs.add(
        TableMetricSpec.gte(
            "CLIENT_QUERY", "scan_efficiency_ratio", 0.80, Duration.ofHours(24).toMillis()));

    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    TableMetricsExporter exporter =
        new TableMetricsExporter(
            repository, properties, specs, registry, "holdem", Clock.fixed(NOW, ZoneOffset.UTC));

    Instant fresh = NOW.minus(Duration.ofHours(1));
    Instant stale = NOW.minus(Duration.ofHours(80));
    double underBudgetDueAt = (double) NOW.minus(Duration.ofHours(12)).toEpochMilli();
    double overBudgetDueAt = (double) NOW.minus(Duration.ofHours(96)).toEpochMilli();

    repository.saveAll(
        List.of(
            // Caught up (null due_at) -> good
            obs(
                OperationType.ORPHAN_FILES_DELETION,
                TableMetrics.DUE_AT,
                null,
                TableMetrics.UNIT_EPOCH_MS,
                fresh),
            // 12h past due under 72h budget -> good
            obs(
                OperationType.ORPHAN_FILES_DELETION,
                TableMetrics.DUE_AT,
                underBudgetDueAt,
                TableMetrics.UNIT_EPOCH_MS,
                fresh),
            // 96h past due under 72h budget -> bad
            obs(
                OperationType.ORPHAN_FILES_DELETION,
                TableMetrics.DUE_AT,
                overBudgetDueAt,
                TableMetrics.UNIT_EPOCH_MS,
                fresh),
            // Broken/missing sentinel (0.0) -> bad
            obs(
                OperationType.ORPHAN_FILES_DELETION,
                TableMetrics.DUE_AT,
                0.0,
                TableMetrics.UNIT_EPOCH_MS,
                fresh),
            // Stale observation (> 72h old) -> stale
            obs(
                OperationType.ORPHAN_FILES_DELETION,
                TableMetrics.DUE_AT,
                null,
                TableMetrics.UNIT_EPOCH_MS,
                stale),
            obs(
                OperationType.ORPHAN_FILES_DELETION,
                TableMetrics.DUE_BYTES,
                1000.0,
                TableMetrics.UNIT_BYTES,
                fresh),
            obs(
                OperationType.ORPHAN_FILES_DELETION,
                TableMetrics.DUE_BYTES,
                2500.0,
                TableMetrics.UNIT_BYTES,
                fresh),
            obs(
                OperationType.ORPHAN_FILES_DELETION,
                TableMetrics.DUE_BYTES,
                9999.0,
                TableMetrics.UNIT_BYTES,
                stale),
            obs("CLIENT_QUERY", "scan_efficiency_ratio", 0.95, TableMetrics.UNIT_RATIO, fresh),
            obs("CLIENT_QUERY", "scan_efficiency_ratio", 0.50, TableMetrics.UNIT_RATIO, fresh)));

    exporter.exportOnce();

    // Cumulative age buckets: 1 caught-up (le=0), +1 at 12h (le=12h..72h -> 2), +1 at 96h (le=7d ->
    // 3)
    assertThat(dueWithin(registry, "holdem", OperationType.ORPHAN_FILES_DELETION, "0"))
        .isEqualTo(1.0);
    assertThat(dueWithin(registry, "holdem", OperationType.ORPHAN_FILES_DELETION, "6h"))
        .isEqualTo(1.0);
    assertThat(dueWithin(registry, "holdem", OperationType.ORPHAN_FILES_DELETION, "12h"))
        .isEqualTo(2.0);
    assertThat(dueWithin(registry, "holdem", OperationType.ORPHAN_FILES_DELETION, "24h"))
        .isEqualTo(2.0);
    assertThat(dueWithin(registry, "holdem", OperationType.ORPHAN_FILES_DELETION, "72h"))
        .isEqualTo(2.0);
    assertThat(dueWithin(registry, "holdem", OperationType.ORPHAN_FILES_DELETION, "7d"))
        .isEqualTo(3.0);
    assertThat(dueWithin(registry, "holdem", OperationType.ORPHAN_FILES_DELETION, "14d"))
        .isEqualTo(3.0);
    assertThat(
            gauge(
                registry,
                TableMetricsExporter.METRIC_TOTAL_TABLES,
                "holdem",
                OperationType.ORPHAN_FILES_DELETION,
                TableMetrics.DUE_AT))
        .isEqualTo(5.0);
    assertThat(
            gauge(
                registry,
                TableMetricsExporter.METRIC_BROKEN_TABLES,
                "holdem",
                OperationType.ORPHAN_FILES_DELETION,
                TableMetrics.DUE_AT))
        .isEqualTo(1.0);
    assertThat(
            gauge(
                registry,
                TableMetricsExporter.METRIC_STALE_TABLES,
                "holdem",
                OperationType.ORPHAN_FILES_DELETION,
                TableMetrics.DUE_AT))
        .isEqualTo(1.0);

    assertThat(
            gauge(
                registry,
                TableMetricsExporter.METRIC_VALUE_SUM,
                "holdem",
                OperationType.ORPHAN_FILES_DELETION,
                TableMetrics.DUE_BYTES))
        .isEqualTo(3500.0);
    assertThat(
            gauge(
                registry,
                TableMetricsExporter.METRIC_STALE_TABLES,
                "holdem",
                OperationType.ORPHAN_FILES_DELETION,
                TableMetrics.DUE_BYTES))
        .isEqualTo(1.0);
    assertThat(
            registry
                .find(TableMetricsExporter.METRIC_GOOD_TABLES)
                .tag("metric", TableMetrics.DUE_BYTES)
                .gauge())
        .isNull();

    assertThat(
            gauge(
                registry,
                TableMetricsExporter.METRIC_GOOD_TABLES,
                "holdem",
                "CLIENT_QUERY",
                "scan_efficiency_ratio"))
        .isEqualTo(1.0);
    assertThat(
            gauge(
                registry,
                TableMetricsExporter.METRIC_BAD_TABLES,
                "holdem",
                "CLIENT_QUERY",
                "scan_efficiency_ratio"))
        .isEqualTo(1.0);
    assertThat(
            gauge(
                registry,
                TableMetricsExporter.METRIC_VALUE_SUM,
                "holdem",
                "CLIENT_QUERY",
                "scan_efficiency_ratio"))
        .isEqualTo(1.45);

    assertThat(
            registry
                .get(TableMetricsExporter.METRIC_LAST_RUN_EPOCH)
                .tag("cluster", "holdem")
                .gauge()
                .value())
        .isEqualTo((double) NOW.getEpochSecond());
  }

  @Test
  void exportOnce_appliesConfiguredThresholdOverrideOnNumericSpec() {
    TableMetricsProperties properties = new TableMetricsProperties();
    ThresholdOverride stricter = new ThresholdOverride();
    stricter.setThreshold(0.90);
    properties.setThresholds(Map.of("CLIENT_QUERY", Map.of("scan_efficiency_ratio", stricter)));

    List<TableMetricSpec> specs =
        List.of(
            TableMetricSpec.gte(
                "CLIENT_QUERY", "scan_efficiency_ratio", 0.70, Duration.ofHours(24).toMillis()));

    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    TableMetricsExporter exporter =
        new TableMetricsExporter(
            repository, properties, specs, registry, "holdem", Clock.fixed(NOW, ZoneOffset.UTC));

    // 0.85: good under 0.70 default, but bad under 0.90 override.
    repository.save(
        obs(
            "CLIENT_QUERY",
            "scan_efficiency_ratio",
            0.85,
            TableMetrics.UNIT_RATIO,
            NOW.minus(Duration.ofHours(1))));

    exporter.exportOnce();

    assertThat(
            gauge(
                registry,
                TableMetricsExporter.METRIC_GOOD_TABLES,
                "holdem",
                "CLIENT_QUERY",
                "scan_efficiency_ratio"))
        .isEqualTo(0.0);
    assertThat(
            gauge(
                registry,
                TableMetricsExporter.METRIC_BAD_TABLES,
                "holdem",
                "CLIENT_QUERY",
                "scan_efficiency_ratio"))
        .isEqualTo(1.0);
  }

  @Test
  void exportOnce_emptyTablePublishesZeros() {
    TableMetricsProperties properties = new TableMetricsProperties();
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    TableMetricsExporter exporter =
        new TableMetricsExporter(
            repository,
            properties,
            defaultSpecs,
            registry,
            "war",
            Clock.fixed(NOW, ZoneOffset.UTC));

    exporter.exportOnce();

    assertThat(
            gauge(
                registry,
                TableMetricsExporter.METRIC_TOTAL_TABLES,
                "war",
                OperationType.ORPHAN_FILES_DELETION,
                TableMetrics.DUE_AT))
        .isEqualTo(0.0);
    assertThat(dueWithin(registry, "war", OperationType.ORPHAN_FILES_DELETION, "24h"))
        .isEqualTo(0.0);
    assertThat(
            gauge(
                registry,
                TableMetricsExporter.METRIC_VALUE_SUM,
                "war",
                OperationType.ORPHAN_FILES_DELETION,
                TableMetrics.DUE_BYTES))
        .isEqualTo(0.0);
    assertThat(
            registry
                .get(TableMetricsExporter.METRIC_LAST_RUN_EPOCH)
                .tag("cluster", "war")
                .gauge()
                .value())
        .isEqualTo((double) NOW.getEpochSecond());
  }

  @Test
  void exportOnce_repositoryFailureIncrementsCounterWithoutUpdatingHeartbeat() {
    TableMetricsRepository brokenRepo = mock(TableMetricsRepository.class);
    when(brokenRepo.summarizeAgeBuckets(
            any(),
            anyString(),
            any(),
            anyDouble(),
            anyDouble(),
            anyDouble(),
            anyDouble(),
            anyDouble(),
            anyDouble(),
            anyDouble(),
            anyDouble(),
            anyDouble()))
        .thenThrow(new RuntimeException("db unavailable"));
    when(brokenRepo.summarizeAggregate(any(), anyString(), any()))
        .thenThrow(new RuntimeException("db unavailable"));

    TableMetricsProperties properties = new TableMetricsProperties();
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    TableMetricsExporter exporter =
        new TableMetricsExporter(
            brokenRepo,
            properties,
            defaultSpecs,
            registry,
            "holdem",
            Clock.fixed(NOW, ZoneOffset.UTC));

    exporter.exportOnce();

    assertThat(
            registry
                .get(TableMetricsExporter.METRIC_EXPORT_FAILURES)
                .tag("cluster", "holdem")
                .counter()
                .count())
        .isEqualTo((double) defaultSpecs.size());
    assertThat(
            registry
                .get(TableMetricsExporter.METRIC_LAST_RUN_EPOCH)
                .tag("cluster", "holdem")
                .gauge()
                .value())
        .isEqualTo(0.0);
    // Unmeasured series report NaN rather than 0.0 so a failed first export cannot look like 0
    // bytes.
    assertThat(
            gauge(
                registry,
                TableMetricsExporter.METRIC_VALUE_SUM,
                "holdem",
                OperationType.ORPHAN_FILES_DELETION,
                TableMetrics.DUE_BYTES))
        .isNaN();
  }

  @Test
  void exportOnce_classifiesLteObservations() {
    TableMetricsProperties properties = new TableMetricsProperties();
    List<TableMetricSpec> specs =
        List.of(
            TableMetricSpec.lte(
                "CLIENT_QUERY", "latency_ms", 100.0, Duration.ofHours(24).toMillis()));

    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    TableMetricsExporter exporter =
        new TableMetricsExporter(
            repository, properties, specs, registry, "holdem", Clock.fixed(NOW, ZoneOffset.UTC));

    Instant fresh = NOW.minus(Duration.ofHours(1));
    Instant stale = NOW.minus(Duration.ofHours(30));
    repository.saveAll(
        List.of(
            obs(
                "CLIENT_QUERY",
                "latency_ms",
                100.0,
                TableMetrics.UNIT_MS,
                fresh), // == cutoff: good
            obs("CLIENT_QUERY", "latency_ms", 101.0, TableMetrics.UNIT_MS, fresh), // > cutoff: bad
            obs("CLIENT_QUERY", "latency_ms", null, TableMetrics.UNIT_MS, fresh), // null: bad
            obs("CLIENT_QUERY", "latency_ms", 50.0, TableMetrics.UNIT_MS, stale))); // stale only

    exporter.exportOnce();

    assertThat(
            gauge(
                registry,
                TableMetricsExporter.METRIC_GOOD_TABLES,
                "holdem",
                "CLIENT_QUERY",
                "latency_ms"))
        .isEqualTo(1.0);
    assertThat(
            gauge(
                registry,
                TableMetricsExporter.METRIC_BAD_TABLES,
                "holdem",
                "CLIENT_QUERY",
                "latency_ms"))
        .isEqualTo(2.0);
    assertThat(
            gauge(
                registry,
                TableMetricsExporter.METRIC_STALE_TABLES,
                "holdem",
                "CLIENT_QUERY",
                "latency_ms"))
        .isEqualTo(1.0);
  }

  @Test
  void exportOnce_partialFailureAfterSuccessUpdatesHealthySeriesAndKeepsPriorHeartbeat() {
    TableMetricsRepository repo = mock(TableMetricsRepository.class);
    TableMetricsRepository.MetricSummary healthyTick1 =
        mock(TableMetricsRepository.MetricSummary.class);
    when(healthyTick1.getFreshSum()).thenReturn(100.0);
    when(healthyTick1.getStaleCount()).thenReturn(0L);
    TableMetricsRepository.MetricSummary healthyTick2 =
        mock(TableMetricsRepository.MetricSummary.class);
    when(healthyTick2.getFreshSum()).thenReturn(250.0);
    when(healthyTick2.getStaleCount()).thenReturn(0L);

    TableMetricsRepository.AgeBucketSummary ageOk =
        mock(TableMetricsRepository.AgeBucketSummary.class);
    when(ageOk.getTotalCount()).thenReturn(5L);

    when(repo.summarizeAgeBuckets(
            any(),
            anyString(),
            any(),
            anyDouble(),
            anyDouble(),
            anyDouble(),
            anyDouble(),
            anyDouble(),
            anyDouble(),
            anyDouble(),
            anyDouble(),
            anyDouble()))
        .thenReturn(ageOk)
        .thenThrow(new RuntimeException("transient db error"));
    when(repo.summarizeAggregate(any(), anyString(), any()))
        .thenReturn(healthyTick1)
        .thenReturn(healthyTick2);

    List<TableMetricSpec> specs =
        List.of(
            TableMetricSpec.ageBuckets(
                OperationType.ORPHAN_FILES_DELETION,
                TableMetrics.DUE_AT,
                Duration.ofHours(72).toMillis()),
            TableMetricSpec.aggregateOnly(
                OperationType.ORPHAN_FILES_DELETION,
                TableMetrics.DUE_BYTES,
                Duration.ofHours(72).toMillis()));

    Instant tick1 = NOW;
    Instant tick2 = NOW.plus(Duration.ofMinutes(5));
    Clock clock = mock(Clock.class);
    when(clock.instant()).thenReturn(tick1, tick2);

    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    TableMetricsExporter exporter =
        new TableMetricsExporter(
            repo, new TableMetricsProperties(), specs, registry, "holdem", clock);

    exporter.exportOnce();
    assertThat(
            registry
                .get(TableMetricsExporter.METRIC_LAST_RUN_EPOCH)
                .tag("cluster", "holdem")
                .gauge()
                .value())
        .isEqualTo((double) tick1.getEpochSecond());

    // Second tick fails age-buckets but succeeds for due_bytes: healthy gauge updates, failure
    // counter increments by 1, and heartbeat retains tick1's timestamp.
    exporter.exportOnce();
    assertThat(
            gauge(
                registry,
                TableMetricsExporter.METRIC_VALUE_SUM,
                "holdem",
                OperationType.ORPHAN_FILES_DELETION,
                TableMetrics.DUE_BYTES))
        .isEqualTo(250.0);
    assertThat(
            registry
                .get(TableMetricsExporter.METRIC_EXPORT_FAILURES)
                .tag("cluster", "holdem")
                .counter()
                .count())
        .isEqualTo(1.0);
    assertThat(
            registry
                .get(TableMetricsExporter.METRIC_LAST_RUN_EPOCH)
                .tag("cluster", "holdem")
                .gauge()
                .value())
        .isEqualTo((double) tick1.getEpochSecond());
  }

  private static double gauge(
      SimpleMeterRegistry registry,
      String name,
      String cluster,
      OperationType opType,
      String metric) {
    return gauge(registry, name, cluster, opType.name(), metric);
  }

  private static double gauge(
      SimpleMeterRegistry registry, String name, String cluster, String source, String metric) {
    return registry
        .get(name)
        .tag("cluster", cluster)
        .tag("source", source)
        .tag("metric", metric)
        .gauge()
        .value();
  }

  private static double dueWithin(
      SimpleMeterRegistry registry, String cluster, OperationType opType, String le) {
    return registry
        .get(TableMetricsExporter.METRIC_DUE_WITHIN_TABLES)
        .tag("cluster", cluster)
        .tag("source", opType.name())
        .tag("metric", TableMetrics.DUE_AT)
        .tag("le", le)
        .gauge()
        .value();
  }

  private static TableMetricsRow obs(
      OperationType opType, String metric, Double value, String unit, Instant observedAt) {
    return obs(opType.name(), metric, value, unit, observedAt);
  }

  private static TableMetricsRow obs(
      String source, String metric, Double value, String unit, Instant observedAt) {
    return TableMetricsRow.builder()
        .tableUuid(UUID.randomUUID().toString())
        .source(source)
        .metric(metric)
        .databaseName("db1")
        .tableName("tbl1")
        .value(value)
        .unit(unit)
        .observedAt(observedAt)
        .build();
  }
}
