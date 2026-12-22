package com.linkedin.openhouse.optimizer.metrics;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyDouble;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.linkedin.openhouse.optimizer.db.OperationType;
import com.linkedin.openhouse.optimizer.db.TableMetricsRow;
import com.linkedin.openhouse.optimizer.repository.TableMetricsRepository;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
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

  @Autowired private TableMetricsRepository repository;

  @Autowired private List<TableMetricSpec> defaultSpecs;

  @Test
  void exportOnce_exportsQueryTimeAgeBucketsAndSum() {
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    TableMetricsExporter exporter =
        new TableMetricsExporter(
            repository, defaultSpecs, registry, "holdem", Clock.fixed(NOW, ZoneOffset.UTC));

    Instant fresh30m = NOW.minus(Duration.ofMinutes(30));
    Instant observed30hAgo = NOW.minus(Duration.ofHours(30));
    Instant observed10dAgo = NOW.minus(Duration.ofDays(10));

    repository.saveAll(
        List.of(
            // 1. Observed 30m ago, caught up (null) -> fresh in 1h..14d, due in 1h..14d
            row(
                OperationType.ORPHAN_FILES_DELETION,
                TableMetrics.DUE_AT,
                null,
                TableMetrics.UNIT_EPOCH_MS,
                fresh30m),
            // 2. Observed 30m ago, 12h overdue -> fresh in 1h..14d, due in 12h..14d
            row(
                OperationType.ORPHAN_FILES_DELETION,
                TableMetrics.DUE_AT,
                (double) NOW.minus(Duration.ofHours(12)).toEpochMilli(),
                TableMetrics.UNIT_EPOCH_MS,
                fresh30m),
            // 3. Observed 30h ago, caught up (null) -> fresh in 48h..14d, due in 48h..14d
            row(
                OperationType.ORPHAN_FILES_DELETION,
                TableMetrics.DUE_AT,
                null,
                TableMetrics.UNIT_EPOCH_MS,
                observed30hAgo),
            // 4. Observed 10d ago, caught up (null) -> fresh in 14d only, due in 14d only
            row(
                OperationType.ORPHAN_FILES_DELETION,
                TableMetrics.DUE_AT,
                null,
                TableMetrics.UNIT_EPOCH_MS,
                observed10dAgo),
            // 5. Observed 30m ago, broken (value=0) -> fresh in 1h..14d, broken=1, never in
            // due_within
            row(
                OperationType.ORPHAN_FILES_DELETION,
                TableMetrics.DUE_AT,
                0.0,
                TableMetrics.UNIT_EPOCH_MS,
                fresh30m),
            // Sum metric (due_bytes): sums all live rows
            row(
                OperationType.ORPHAN_FILES_DELETION,
                TableMetrics.DUE_BYTES,
                1000.0,
                TableMetrics.UNIT_BYTES,
                fresh30m),
            row(
                OperationType.ORPHAN_FILES_DELETION,
                TableMetrics.DUE_BYTES,
                2500.0,
                TableMetrics.UNIT_BYTES,
                observed10dAgo)));

    exporter.exportOnce();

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

    // Cumulative fresh_within: #1,#2,#5 in 1h..24h (3); +#3 in 48h..7d (4); +#4 in 14d (5)
    assertThat(freshWithin(registry, "holdem", OperationType.ORPHAN_FILES_DELETION, "1h"))
        .isEqualTo(3.0);
    assertThat(freshWithin(registry, "holdem", OperationType.ORPHAN_FILES_DELETION, "24h"))
        .isEqualTo(3.0);
    assertThat(freshWithin(registry, "holdem", OperationType.ORPHAN_FILES_DELETION, "48h"))
        .isEqualTo(4.0);
    assertThat(freshWithin(registry, "holdem", OperationType.ORPHAN_FILES_DELETION, "7d"))
        .isEqualTo(4.0);
    assertThat(freshWithin(registry, "holdem", OperationType.ORPHAN_FILES_DELETION, "14d"))
        .isEqualTo(5.0);

    // Cumulative due_within: #1 in 1h..6h (1); +#2 in 12h..24h (2); +#3 in 48h..7d (3); +#4 in 14d
    // (4)
    assertThat(dueWithin(registry, "holdem", OperationType.ORPHAN_FILES_DELETION, "1h"))
        .isEqualTo(1.0);
    assertThat(dueWithin(registry, "holdem", OperationType.ORPHAN_FILES_DELETION, "6h"))
        .isEqualTo(1.0);
    assertThat(dueWithin(registry, "holdem", OperationType.ORPHAN_FILES_DELETION, "12h"))
        .isEqualTo(2.0);
    assertThat(dueWithin(registry, "holdem", OperationType.ORPHAN_FILES_DELETION, "24h"))
        .isEqualTo(2.0);
    assertThat(dueWithin(registry, "holdem", OperationType.ORPHAN_FILES_DELETION, "48h"))
        .isEqualTo(3.0);
    assertThat(dueWithin(registry, "holdem", OperationType.ORPHAN_FILES_DELETION, "72h"))
        .isEqualTo(3.0);
    assertThat(dueWithin(registry, "holdem", OperationType.ORPHAN_FILES_DELETION, "7d"))
        .isEqualTo(3.0);
    assertThat(dueWithin(registry, "holdem", OperationType.ORPHAN_FILES_DELETION, "14d"))
        .isEqualTo(4.0);

    // Sum metric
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
                TableMetricsExporter.METRIC_TOTAL_TABLES,
                "holdem",
                OperationType.ORPHAN_FILES_DELETION,
                TableMetrics.DUE_BYTES))
        .isEqualTo(2.0);
  }

  @Test
  void exportOnce_emptyTableProducesZeroGaugesAndUpdatesHeartbeat() {
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    TableMetricsExporter exporter =
        new TableMetricsExporter(
            repository, defaultSpecs, registry, "war", Clock.fixed(NOW, ZoneOffset.UTC));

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
    assertThat(freshWithin(registry, "war", OperationType.ORPHAN_FILES_DELETION, "24h"))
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
  void exportOnce_repositoryFailureLeavesGaugesNaNAndIncrementsCounter() {
    TableMetricsRepository brokenRepo = mock(TableMetricsRepository.class);
    when(brokenRepo.summarizeAgeBuckets(
            any(),
            anyString(),
            any(),
            any(),
            any(),
            any(),
            any(),
            any(),
            any(),
            any(),
            anyDouble(),
            anyDouble(),
            anyDouble(),
            anyDouble(),
            anyDouble(),
            anyDouble(),
            anyDouble(),
            anyDouble()))
        .thenThrow(new RuntimeException("db unavailable"));
    when(brokenRepo.summarizeSum(any(), anyString()))
        .thenThrow(new RuntimeException("db unavailable"));

    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    TableMetricsExporter exporter =
        new TableMetricsExporter(
            brokenRepo, defaultSpecs, registry, "holdem", Clock.fixed(NOW, ZoneOffset.UTC));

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
    assertThat(
            gauge(
                registry,
                TableMetricsExporter.METRIC_VALUE_SUM,
                "holdem",
                OperationType.ORPHAN_FILES_DELETION,
                TableMetrics.DUE_BYTES))
        .isNaN();
    assertThat(dueWithin(registry, "holdem", OperationType.ORPHAN_FILES_DELETION, "24h")).isNaN();
  }

  @Test
  void exportOnce_partialFailureAfterSuccessUpdatesHealthySeriesAndKeepsPriorHeartbeat() {
    TableMetricsRepository repo = mock(TableMetricsRepository.class);
    TableMetricsRepository.SumSummary sumTick1 = mock(TableMetricsRepository.SumSummary.class);
    when(sumTick1.getTotalCount()).thenReturn(2L);
    when(sumTick1.getValueSum()).thenReturn(100.0);
    TableMetricsRepository.SumSummary sumTick2 = mock(TableMetricsRepository.SumSummary.class);
    when(sumTick2.getTotalCount()).thenReturn(3L);
    when(sumTick2.getValueSum()).thenReturn(250.0);

    TableMetricsRepository.AgeBucketSummary ageOk =
        mock(TableMetricsRepository.AgeBucketSummary.class);
    when(ageOk.getTotalCount()).thenReturn(5L);

    when(repo.summarizeAgeBuckets(
            any(),
            anyString(),
            any(),
            any(),
            any(),
            any(),
            any(),
            any(),
            any(),
            any(),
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
    when(repo.summarizeSum(any(), anyString())).thenReturn(sumTick1).thenReturn(sumTick2);

    List<TableMetricSpec> specs =
        List.of(
            TableMetricSpec.ageBuckets(OperationType.ORPHAN_FILES_DELETION, TableMetrics.DUE_AT),
            TableMetricSpec.sum(OperationType.ORPHAN_FILES_DELETION, TableMetrics.DUE_BYTES));

    Instant tick1 = NOW;
    Instant tick2 = NOW.plus(Duration.ofMinutes(5));
    Clock clock = mock(Clock.class);
    when(clock.instant()).thenReturn(tick1, tick2);

    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    TableMetricsExporter exporter =
        new TableMetricsExporter(repo, specs, registry, "holdem", clock);

    exporter.exportOnce();
    assertThat(
            registry
                .get(TableMetricsExporter.METRIC_LAST_RUN_EPOCH)
                .tag("cluster", "holdem")
                .gauge()
                .value())
        .isEqualTo((double) tick1.getEpochSecond());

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
    return registry
        .get(name)
        .tag("cluster", cluster)
        .tag("source", opType.name())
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

  private static double freshWithin(
      SimpleMeterRegistry registry, String cluster, OperationType opType, String le) {
    return registry
        .get(TableMetricsExporter.METRIC_FRESH_WITHIN_TABLES)
        .tag("cluster", cluster)
        .tag("source", opType.name())
        .tag("metric", TableMetrics.DUE_AT)
        .tag("le", le)
        .gauge()
        .value();
  }

  private static TableMetricsRow row(
      OperationType opType, String metric, Double value, String unit, Instant observedAt) {
    return TableMetricsRow.builder()
        .tableUuid(UUID.randomUUID().toString())
        .source(opType.name())
        .metric(metric)
        .databaseName("db1")
        .tableName("tbl1")
        .value(value)
        .unit(unit)
        .observedAt(observedAt)
        .build();
  }
}
