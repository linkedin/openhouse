package com.linkedin.openhouse.optimizer.observation;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyDouble;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.linkedin.openhouse.optimizer.db.OperationType;
import com.linkedin.openhouse.optimizer.db.TableObservationsRow;
import com.linkedin.openhouse.optimizer.observation.ObservationProperties.ThresholdOverride;
import com.linkedin.openhouse.optimizer.repository.TableObservationsRepository;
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
class ObservationMetricsExporterTest {

  private static final Instant NOW = Instant.parse("2026-12-08T12:00:00Z");

  @Autowired TableObservationsRepository repository;
  @Autowired List<ObservationMetricSpec> defaultSpecs;

  @Test
  void exportOnce_evaluatesAgeBucketsNoneAndCustomGteSpecsGenerically() {
    ObservationProperties properties = new ObservationProperties();
    properties.setClusterId("holdem");

    // Register a non-job scope measurement in code as an ObservationMetricSpec (GTE >= 0.80).
    List<ObservationMetricSpec> specs = new ArrayList<>(defaultSpecs);
    specs.add(
        ObservationMetricSpec.gte(
            "CLIENT_QUERY", "scan_efficiency_ratio", 0.80, Duration.ofHours(24).toMillis()));

    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    ObservationMetricsExporter exporter =
        new ObservationMetricsExporter(
            repository, properties, specs, registry, Clock.fixed(NOW, ZoneOffset.UTC));

    Instant fresh = NOW.minus(Duration.ofHours(1));
    Instant stale = NOW.minus(Duration.ofHours(80));
    double underBudgetDueAt = (double) NOW.minus(Duration.ofHours(12)).toEpochMilli();
    double overBudgetDueAt = (double) NOW.minus(Duration.ofHours(96)).toEpochMilli();

    repository.saveAll(
        List.of(
            // Caught up (null due_at) -> good
            obs(
                OperationType.ORPHAN_FILES_DELETION,
                ObservationMetrics.DUE_AT,
                null,
                ObservationMetrics.UNIT_EPOCH_MS,
                fresh),
            // 12h past due under 72h budget -> good
            obs(
                OperationType.ORPHAN_FILES_DELETION,
                ObservationMetrics.DUE_AT,
                underBudgetDueAt,
                ObservationMetrics.UNIT_EPOCH_MS,
                fresh),
            // 96h past due under 72h budget -> bad
            obs(
                OperationType.ORPHAN_FILES_DELETION,
                ObservationMetrics.DUE_AT,
                overBudgetDueAt,
                ObservationMetrics.UNIT_EPOCH_MS,
                fresh),
            // Broken/missing sentinel (0.0) -> bad
            obs(
                OperationType.ORPHAN_FILES_DELETION,
                ObservationMetrics.DUE_AT,
                0.0,
                ObservationMetrics.UNIT_EPOCH_MS,
                fresh),
            // Stale observation (> 72h old) -> stale
            obs(
                OperationType.ORPHAN_FILES_DELETION,
                ObservationMetrics.DUE_AT,
                null,
                ObservationMetrics.UNIT_EPOCH_MS,
                stale),
            obs(
                OperationType.ORPHAN_FILES_DELETION,
                ObservationMetrics.DUE_BYTES,
                1000.0,
                ObservationMetrics.UNIT_BYTES,
                fresh),
            obs(
                OperationType.ORPHAN_FILES_DELETION,
                ObservationMetrics.DUE_BYTES,
                2500.0,
                ObservationMetrics.UNIT_BYTES,
                fresh),
            obs(
                OperationType.ORPHAN_FILES_DELETION,
                ObservationMetrics.DUE_BYTES,
                9999.0,
                ObservationMetrics.UNIT_BYTES,
                stale),
            obs(
                "CLIENT_QUERY",
                "scan_efficiency_ratio",
                0.95,
                ObservationMetrics.UNIT_RATIO,
                fresh),
            obs(
                "CLIENT_QUERY",
                "scan_efficiency_ratio",
                0.50,
                ObservationMetrics.UNIT_RATIO,
                fresh)));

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
                ObservationMetricsExporter.METRIC_TOTAL_TABLES,
                "holdem",
                OperationType.ORPHAN_FILES_DELETION,
                ObservationMetrics.DUE_AT))
        .isEqualTo(5.0);
    assertThat(
            gauge(
                registry,
                ObservationMetricsExporter.METRIC_BROKEN_TABLES,
                "holdem",
                OperationType.ORPHAN_FILES_DELETION,
                ObservationMetrics.DUE_AT))
        .isEqualTo(1.0);
    assertThat(
            gauge(
                registry,
                ObservationMetricsExporter.METRIC_STALE_TABLES,
                "holdem",
                OperationType.ORPHAN_FILES_DELETION,
                ObservationMetrics.DUE_AT))
        .isEqualTo(1.0);

    assertThat(
            gauge(
                registry,
                ObservationMetricsExporter.METRIC_VALUE_SUM,
                "holdem",
                OperationType.ORPHAN_FILES_DELETION,
                ObservationMetrics.DUE_BYTES))
        .isEqualTo(3500.0);
    assertThat(
            gauge(
                registry,
                ObservationMetricsExporter.METRIC_STALE_TABLES,
                "holdem",
                OperationType.ORPHAN_FILES_DELETION,
                ObservationMetrics.DUE_BYTES))
        .isEqualTo(1.0);
    assertThat(
            registry
                .find(ObservationMetricsExporter.METRIC_GOOD_TABLES)
                .tag("metric", ObservationMetrics.DUE_BYTES)
                .gauge())
        .isNull();

    assertThat(
            gauge(
                registry,
                ObservationMetricsExporter.METRIC_GOOD_TABLES,
                "holdem",
                "CLIENT_QUERY",
                "scan_efficiency_ratio"))
        .isEqualTo(1.0);
    assertThat(
            gauge(
                registry,
                ObservationMetricsExporter.METRIC_BAD_TABLES,
                "holdem",
                "CLIENT_QUERY",
                "scan_efficiency_ratio"))
        .isEqualTo(1.0);
    assertThat(
            gauge(
                registry,
                ObservationMetricsExporter.METRIC_VALUE_SUM,
                "holdem",
                "CLIENT_QUERY",
                "scan_efficiency_ratio"))
        .isEqualTo(1.45);

    assertThat(
            registry
                .get(ObservationMetricsExporter.METRIC_LAST_RUN_EPOCH)
                .tag("cluster", "holdem")
                .gauge()
                .value())
        .isEqualTo((double) NOW.getEpochSecond());
  }

  @Test
  void exportOnce_appliesConfiguredThresholdOverrideOnNumericSpec() {
    ObservationProperties properties = new ObservationProperties();
    properties.setClusterId("holdem");
    ThresholdOverride stricter = new ThresholdOverride();
    stricter.setThreshold(0.90);
    properties.setThresholds(Map.of("CLIENT_QUERY", Map.of("scan_efficiency_ratio", stricter)));

    List<ObservationMetricSpec> specs =
        List.of(
            ObservationMetricSpec.gte(
                "CLIENT_QUERY", "scan_efficiency_ratio", 0.70, Duration.ofHours(24).toMillis()));

    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    ObservationMetricsExporter exporter =
        new ObservationMetricsExporter(
            repository, properties, specs, registry, Clock.fixed(NOW, ZoneOffset.UTC));

    // 0.85: good under 0.70 default, but bad under 0.90 override.
    repository.save(
        obs(
            "CLIENT_QUERY",
            "scan_efficiency_ratio",
            0.85,
            ObservationMetrics.UNIT_RATIO,
            NOW.minus(Duration.ofHours(1))));

    exporter.exportOnce();

    assertThat(
            gauge(
                registry,
                ObservationMetricsExporter.METRIC_GOOD_TABLES,
                "holdem",
                "CLIENT_QUERY",
                "scan_efficiency_ratio"))
        .isEqualTo(0.0);
    assertThat(
            gauge(
                registry,
                ObservationMetricsExporter.METRIC_BAD_TABLES,
                "holdem",
                "CLIENT_QUERY",
                "scan_efficiency_ratio"))
        .isEqualTo(1.0);
  }

  @Test
  void exportOnce_emptyTablePublishesZeros() {
    ObservationProperties properties = new ObservationProperties();
    properties.setClusterId("war");
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    ObservationMetricsExporter exporter =
        new ObservationMetricsExporter(
            repository, properties, defaultSpecs, registry, Clock.fixed(NOW, ZoneOffset.UTC));

    exporter.exportOnce();

    assertThat(
            gauge(
                registry,
                ObservationMetricsExporter.METRIC_TOTAL_TABLES,
                "war",
                OperationType.ORPHAN_FILES_DELETION,
                ObservationMetrics.DUE_AT))
        .isEqualTo(0.0);
    assertThat(dueWithin(registry, "war", OperationType.ORPHAN_FILES_DELETION, "24h"))
        .isEqualTo(0.0);
    assertThat(
            gauge(
                registry,
                ObservationMetricsExporter.METRIC_VALUE_SUM,
                "war",
                OperationType.ORPHAN_FILES_DELETION,
                ObservationMetrics.DUE_BYTES))
        .isEqualTo(0.0);
    assertThat(
            registry
                .get(ObservationMetricsExporter.METRIC_LAST_RUN_EPOCH)
                .tag("cluster", "war")
                .gauge()
                .value())
        .isEqualTo((double) NOW.getEpochSecond());
  }

  @Test
  void exportOnce_repositoryFailureIncrementsCounterWithoutUpdatingHeartbeat() {
    TableObservationsRepository brokenRepo = mock(TableObservationsRepository.class);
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

    ObservationProperties properties = new ObservationProperties();
    properties.setClusterId("holdem");
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    ObservationMetricsExporter exporter =
        new ObservationMetricsExporter(
            brokenRepo, properties, defaultSpecs, registry, Clock.fixed(NOW, ZoneOffset.UTC));

    exporter.exportOnce();

    assertThat(
            registry
                .get(ObservationMetricsExporter.METRIC_EXPORT_FAILURES)
                .tag("cluster", "holdem")
                .counter()
                .count())
        .isEqualTo((double) defaultSpecs.size());
    assertThat(
            registry
                .get(ObservationMetricsExporter.METRIC_LAST_RUN_EPOCH)
                .tag("cluster", "holdem")
                .gauge()
                .value())
        .isEqualTo(0.0);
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
      SimpleMeterRegistry registry, String name, String cluster, String scope, String metric) {
    return registry
        .get(name)
        .tag("cluster", cluster)
        .tag("scope", scope)
        .tag("metric", metric)
        .gauge()
        .value();
  }

  private static double dueWithin(
      SimpleMeterRegistry registry, String cluster, OperationType opType, String le) {
    return registry
        .get(ObservationMetricsExporter.METRIC_DUE_WITHIN_TABLES)
        .tag("cluster", cluster)
        .tag("scope", opType.name())
        .tag("metric", ObservationMetrics.DUE_AT)
        .tag("le", le)
        .gauge()
        .value();
  }

  private static TableObservationsRow obs(
      OperationType opType, String metric, Double value, String unit, Instant observedAt) {
    return obs(opType.name(), metric, value, unit, observedAt);
  }

  private static TableObservationsRow obs(
      String scope, String metric, Double value, String unit, Instant observedAt) {
    return TableObservationsRow.builder()
        .tableUuid(UUID.randomUUID().toString())
        .scope(scope)
        .metric(metric)
        .databaseName("db1")
        .tableName("tbl1")
        .value(value)
        .unit(unit)
        .observedAt(observedAt)
        .build();
  }
}
