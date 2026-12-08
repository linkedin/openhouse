package com.linkedin.openhouse.optimizer.observation;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyDouble;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.linkedin.openhouse.optimizer.db.ObservationUnit;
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
  void exportOnce_evaluatesLteNoneAndCustomGteSpecsGenerically() {
    ObservationProperties properties = new ObservationProperties();
    properties.setClusterId("holdem");

    // Register a new measurement type in code as an ObservationMetricSpec (GTE >= 0.80).
    List<ObservationMetricSpec> specs = new ArrayList<>(defaultSpecs);
    specs.add(
        ObservationMetricSpec.gte(
            OperationType.TABLE_STATS_COLLECTION,
            "scan_efficiency_ratio",
            0.80,
            Duration.ofHours(24).toMillis()));

    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    ObservationMetricsExporter exporter =
        new ObservationMetricsExporter(
            repository, properties, specs, registry, Clock.fixed(NOW, ZoneOffset.UTC));

    Instant fresh = NOW.minus(Duration.ofHours(1));
    Instant stale = NOW.minus(Duration.ofHours(80));
    double underBudgetMs = Duration.ofHours(12).toMillis();
    double overBudgetMs = Duration.ofHours(96).toMillis();

    repository.saveAll(
        List.of(
            obs(
                OperationType.ORPHAN_FILES_DELETION,
                ObservationMetrics.OVERDUE_TIME,
                underBudgetMs,
                ObservationUnit.MS,
                fresh),
            obs(
                OperationType.ORPHAN_FILES_DELETION,
                ObservationMetrics.OVERDUE_TIME,
                overBudgetMs,
                ObservationUnit.MS,
                fresh),
            obs(
                OperationType.ORPHAN_FILES_DELETION,
                ObservationMetrics.OVERDUE_TIME,
                null,
                ObservationUnit.MS,
                fresh),
            obs(
                OperationType.ORPHAN_FILES_DELETION,
                ObservationMetrics.OVERDUE_TIME,
                0.0,
                ObservationUnit.MS,
                stale),
            obs(
                OperationType.ORPHAN_FILES_DELETION,
                ObservationMetrics.OVERDUE_BYTES,
                1000.0,
                ObservationUnit.BYTES,
                fresh),
            obs(
                OperationType.ORPHAN_FILES_DELETION,
                ObservationMetrics.OVERDUE_BYTES,
                2500.0,
                ObservationUnit.BYTES,
                fresh),
            obs(
                OperationType.ORPHAN_FILES_DELETION,
                ObservationMetrics.OVERDUE_BYTES,
                9999.0,
                ObservationUnit.BYTES,
                stale),
            obs(
                OperationType.TABLE_STATS_COLLECTION,
                "scan_efficiency_ratio",
                0.95,
                ObservationUnit.COUNT,
                fresh),
            obs(
                OperationType.TABLE_STATS_COLLECTION,
                "scan_efficiency_ratio",
                0.50,
                ObservationUnit.COUNT,
                fresh)));

    exporter.exportOnce();

    assertThat(
            gauge(
                registry,
                ObservationMetricsExporter.METRIC_GOOD_TABLES,
                "holdem",
                OperationType.ORPHAN_FILES_DELETION,
                ObservationMetrics.OVERDUE_TIME))
        .isEqualTo(1.0);
    assertThat(
            gauge(
                registry,
                ObservationMetricsExporter.METRIC_BAD_TABLES,
                "holdem",
                OperationType.ORPHAN_FILES_DELETION,
                ObservationMetrics.OVERDUE_TIME))
        .isEqualTo(2.0);
    assertThat(
            gauge(
                registry,
                ObservationMetricsExporter.METRIC_STALE_TABLES,
                "holdem",
                OperationType.ORPHAN_FILES_DELETION,
                ObservationMetrics.OVERDUE_TIME))
        .isEqualTo(1.0);

    assertThat(
            gauge(
                registry,
                ObservationMetricsExporter.METRIC_VALUE_SUM,
                "holdem",
                OperationType.ORPHAN_FILES_DELETION,
                ObservationMetrics.OVERDUE_BYTES))
        .isEqualTo(3500.0);
    assertThat(
            gauge(
                registry,
                ObservationMetricsExporter.METRIC_STALE_TABLES,
                "holdem",
                OperationType.ORPHAN_FILES_DELETION,
                ObservationMetrics.OVERDUE_BYTES))
        .isEqualTo(1.0);
    assertThat(
            registry
                .find(ObservationMetricsExporter.METRIC_GOOD_TABLES)
                .tag("metric", ObservationMetrics.OVERDUE_BYTES)
                .gauge())
        .isNull();

    assertThat(
            gauge(
                registry,
                ObservationMetricsExporter.METRIC_GOOD_TABLES,
                "holdem",
                OperationType.TABLE_STATS_COLLECTION,
                "scan_efficiency_ratio"))
        .isEqualTo(1.0);
    assertThat(
            gauge(
                registry,
                ObservationMetricsExporter.METRIC_BAD_TABLES,
                "holdem",
                OperationType.TABLE_STATS_COLLECTION,
                "scan_efficiency_ratio"))
        .isEqualTo(1.0);
    assertThat(
            gauge(
                registry,
                ObservationMetricsExporter.METRIC_VALUE_SUM,
                "holdem",
                OperationType.TABLE_STATS_COLLECTION,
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
  void exportOnce_appliesConfiguredThresholdOverride() {
    ObservationProperties properties = new ObservationProperties();
    properties.setClusterId("holdem");
    ThresholdOverride tighter = new ThresholdOverride();
    tighter.setThreshold((double) Duration.ofHours(6).toMillis());
    properties.setThresholds(
        Map.of(
            OperationType.ORPHAN_FILES_DELETION, Map.of(ObservationMetrics.OVERDUE_TIME, tighter)));

    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    ObservationMetricsExporter exporter =
        new ObservationMetricsExporter(
            repository, properties, defaultSpecs, registry, Clock.fixed(NOW, ZoneOffset.UTC));

    // 12h overdue: would be good under 72h default, but bad under 6h override.
    repository.save(
        obs(
            OperationType.ORPHAN_FILES_DELETION,
            ObservationMetrics.OVERDUE_TIME,
            (double) Duration.ofHours(12).toMillis(),
            ObservationUnit.MS,
            NOW.minus(Duration.ofHours(1))));

    exporter.exportOnce();

    assertThat(
            gauge(
                registry,
                ObservationMetricsExporter.METRIC_GOOD_TABLES,
                "holdem",
                OperationType.ORPHAN_FILES_DELETION,
                ObservationMetrics.OVERDUE_TIME))
        .isEqualTo(0.0);
    assertThat(
            gauge(
                registry,
                ObservationMetricsExporter.METRIC_BAD_TABLES,
                "holdem",
                OperationType.ORPHAN_FILES_DELETION,
                ObservationMetrics.OVERDUE_TIME))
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
                ObservationMetricsExporter.METRIC_GOOD_TABLES,
                "war",
                OperationType.ORPHAN_FILES_DELETION,
                ObservationMetrics.OVERDUE_TIME))
        .isEqualTo(0.0);
    assertThat(
            gauge(
                registry,
                ObservationMetricsExporter.METRIC_VALUE_SUM,
                "war",
                OperationType.ORPHAN_FILES_DELETION,
                ObservationMetrics.OVERDUE_BYTES))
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
    when(brokenRepo.summarizeLte(any(), anyString(), any(), anyDouble()))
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
    return registry
        .get(name)
        .tag("cluster", cluster)
        .tag("operation_type", opType.name())
        .tag("metric", metric)
        .gauge()
        .value();
  }

  private static TableObservationsRow obs(
      OperationType opType, String metric, Double value, ObservationUnit unit, Instant observedAt) {
    return TableObservationsRow.builder()
        .tableUuid(UUID.randomUUID().toString())
        .operationType(opType)
        .metric(metric)
        .databaseName("db1")
        .tableName("tbl1")
        .value(value)
        .unit(unit)
        .observedAt(observedAt)
        .build();
  }
}
