package com.linkedin.openhouse.optimizer.repository;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.linkedin.openhouse.optimizer.db.OperationType;
import com.linkedin.openhouse.optimizer.db.TableMetricsId;
import com.linkedin.openhouse.optimizer.db.TableMetricsRow;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.dao.DataAccessException;
import org.springframework.test.context.TestPropertySource;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

@SpringBootTest
@TestPropertySource(locations = "classpath:optimizer-mysql-testcontainers.properties")
@Transactional
class TableMetricsRepositoryTest {

  @Autowired TableMetricsRepository repository;

  @Test
  void upsertAll_overwritesLatestPerTableSourceAndMetric() {
    String tableUuid = UUID.randomUUID().toString();
    Instant firstAt = Instant.parse("2026-12-08T00:00:00Z");
    Instant secondAt = Instant.parse("2026-12-08T01:00:00Z");

    repository.upsertAll(
        List.of(
            TableMetricsRow.builder()
                .tableUuid(tableUuid)
                .source(OperationType.ORPHAN_FILES_DELETION.name())
                .metric("due_at")
                .databaseName("db1")
                .tableName("tbl1")
                .value(1_700_000_000_000.0)
                .unit("epoch_ms")
                .observedAt(firstAt)
                .jobId("job-1")
                .build()));

    repository.upsertAll(
        List.of(
            TableMetricsRow.builder()
                .tableUuid(tableUuid)
                .source(OperationType.ORPHAN_FILES_DELETION.name())
                .metric("due_at")
                .databaseName("db1")
                .tableName("tbl1")
                .value(0.0)
                .unit("epoch_ms")
                .observedAt(secondAt)
                .jobId("job-2")
                .build()));
    List<TableMetricsRow> rows = repository.findByTableUuid(tableUuid);
    assertThat(rows).hasSize(1);
    assertThat(rows.get(0).getValue()).isEqualTo(0.0);
    assertThat(rows.get(0).getObservedAt()).isEqualTo(secondAt);
    assertThat(rows.get(0).getJobId()).isEqualTo("job-2");
  }

  @Test
  void upsertAll_ignoresStaleOutOfOrderObservation() {
    String tableUuid = UUID.randomUUID().toString();
    Instant newerAt = Instant.parse("2026-12-08T11:00:00Z");
    Instant olderAt = Instant.parse("2026-12-08T10:00:00Z");

    repository.upsertAll(
        List.of(
            TableMetricsRow.builder()
                .tableUuid(tableUuid)
                .source(OperationType.ORPHAN_FILES_DELETION.name())
                .metric("due_at")
                .databaseName("db_new")
                .tableName("tbl_new")
                .value(0.0)
                .unit("epoch_ms")
                .observedAt(newerAt)
                .jobId("job-newer")
                .build()));

    repository.upsertAll(
        List.of(
            TableMetricsRow.builder()
                .tableUuid(tableUuid)
                .source(OperationType.ORPHAN_FILES_DELETION.name())
                .metric("due_at")
                .databaseName("db_old")
                .tableName("tbl_old")
                .value(1_700_000_000_000.0)
                .unit("ms")
                .observedAt(olderAt)
                .jobId("job-older")
                .build()));

    List<TableMetricsRow> rows = repository.findByTableUuid(tableUuid);
    assertThat(rows).hasSize(1);
    TableMetricsRow stored = rows.get(0);
    assertThat(stored.getDatabaseName()).isEqualTo("db_new");
    assertThat(stored.getTableName()).isEqualTo("tbl_new");
    assertThat(stored.getValue()).isEqualTo(0.0);
    assertThat(stored.getUnit()).isEqualTo("epoch_ms");
    assertThat(stored.getObservedAt()).isEqualTo(newerAt);
    assertThat(stored.getJobId()).isEqualTo("job-newer");
  }

  @Test
  void upsertAll_multipleMetricsAndNullValue_persistsDistinctRows() {
    String tableUuid = UUID.randomUUID().toString();
    Instant now = Instant.parse("2026-12-08T02:00:00Z");

    repository.upsertAll(
        List.of(
            TableMetricsRow.builder()
                .tableUuid(tableUuid)
                .source(OperationType.ORPHAN_FILES_DELETION.name())
                .metric("due_at")
                .databaseName("db1")
                .tableName("tbl1")
                .value(null)
                .unit("epoch_ms")
                .observedAt(now)
                .build(),
            TableMetricsRow.builder()
                .tableUuid(tableUuid)
                .source(OperationType.ORPHAN_FILES_DELETION.name())
                .metric("due_bytes")
                .databaseName("db1")
                .tableName("tbl1")
                .value(1024.0)
                .unit("bytes")
                .observedAt(now)
                .build(),
            TableMetricsRow.builder()
                .tableUuid(tableUuid)
                .source("CLIENT")
                .metric("scan_efficiency_ratio")
                .databaseName("db1")
                .tableName("tbl1")
                .value(0.85)
                .unit("ratio")
                .observedAt(now)
                .build()));

    Optional<TableMetricsRow> timeRow =
        repository.findById(
            new TableMetricsId(tableUuid, OperationType.ORPHAN_FILES_DELETION.name(), "due_at"));
    assertThat(timeRow).isPresent();
    assertThat(timeRow.get().getValue()).isNull();

    assertThat(
            repository.findByTableUuidAndSource(
                tableUuid, OperationType.ORPHAN_FILES_DELETION.name()))
        .hasSize(2);
    assertThat(repository.findByTableUuidAndSource(tableUuid, "CLIENT")).hasSize(1);
    assertThat(repository.findByTableUuid(tableUuid)).hasSize(3);
  }

  @Test
  void deleteByTableUuid_removesOnlyThatTablesRows() {
    String dropped = UUID.randomUUID().toString();
    String kept = UUID.randomUUID().toString();
    Instant now = Instant.parse("2026-12-08T03:00:00Z");

    repository.upsertAll(
        List.of(
            TableMetricsRow.builder()
                .tableUuid(dropped)
                .source(OperationType.TABLE_STATS_COLLECTION.name())
                .metric("due_at")
                .databaseName("db1")
                .tableName("dropped")
                .value(0.0)
                .unit("epoch_ms")
                .observedAt(now)
                .build(),
            TableMetricsRow.builder()
                .tableUuid(kept)
                .source(OperationType.TABLE_STATS_COLLECTION.name())
                .metric("due_at")
                .databaseName("db1")
                .tableName("kept")
                .value(0.0)
                .unit("epoch_ms")
                .observedAt(now)
                .build()));

    int deleted = repository.deleteByTableUuid(dropped);

    assertThat(deleted).isEqualTo(1);
    assertThat(repository.findByTableUuid(dropped)).isEmpty();
    assertThat(repository.findByTableUuid(kept)).hasSize(1);
  }

  @Test
  void upsertAll_emptyList_isNoOp() {
    repository.upsertAll(List.of());
    repository.upsertAll(null);
  }

  @Test
  @Transactional(propagation = Propagation.NOT_SUPPORTED)
  void upsertAll_secondBatchFailureRollsBackFirstBatch() {
    String tableUuid = UUID.randomUUID().toString();
    Instant now = Instant.parse("2026-12-08T00:00:00Z");
    List<TableMetricsRow> rows = new ArrayList<>(501);
    for (int i = 0; i < 500; i++) {
      rows.add(
          TableMetricsRow.builder()
              .tableUuid(tableUuid)
              .source(OperationType.ORPHAN_FILES_DELETION.name())
              .metric("metric_" + i)
              .databaseName("db1")
              .tableName("tbl1")
              .value((double) i)
              .unit("count")
              .observedAt(now)
              .build());
    }
    // 501st row lands in the second batch and violates NOT NULL on unit.
    rows.add(
        TableMetricsRow.builder()
            .tableUuid(tableUuid)
            .source(OperationType.ORPHAN_FILES_DELETION.name())
            .metric("metric_bad")
            .databaseName("db1")
            .tableName("tbl1")
            .value(1.0)
            .unit(null)
            .observedAt(now)
            .build());

    try {
      assertThatThrownBy(() -> repository.upsertAll(rows)).isInstanceOf(DataAccessException.class);
      assertThat(repository.findByTableUuid(tableUuid)).isEmpty();
    } finally {
      repository.deleteByTableUuid(tableUuid);
    }
  }

  @Test
  void insertIgnoreAll_insertsMissingAndDoesNotOverwriteExisting() {
    String tableUuid = UUID.randomUUID().toString();
    Instant earlier = Instant.parse("2026-12-08T00:00:00Z");
    Instant later = Instant.parse("2026-12-09T00:00:00Z");

    repository.upsertAll(
        List.of(
            TableMetricsRow.builder()
                .tableUuid(tableUuid)
                .source(OperationType.TABLE_STATS_COLLECTION.name())
                .metric("due_at")
                .databaseName("db1")
                .tableName("tbl1")
                .value(1000.0)
                .unit("epoch_ms")
                .observedAt(earlier)
                .jobId("real-job")
                .build()));

    repository.insertIgnoreAll(
        List.of(
            // Existing key with newer timestamp must NOT be overwritten by INSERT IGNORE.
            TableMetricsRow.builder()
                .tableUuid(tableUuid)
                .source(OperationType.TABLE_STATS_COLLECTION.name())
                .metric("due_at")
                .databaseName("db1")
                .tableName("tbl1")
                .value(null)
                .unit("epoch_ms")
                .observedAt(later)
                .jobId(null)
                .build(),
            // Missing key MUST be inserted.
            TableMetricsRow.builder()
                .tableUuid(tableUuid)
                .source(OperationType.ORPHAN_FILES_DELETION.name())
                .metric("due_at")
                .databaseName("db1")
                .tableName("tbl1")
                .value(null)
                .unit("epoch_ms")
                .observedAt(later)
                .jobId(null)
                .build()));

    List<TableMetricsRow> rows = repository.findByTableUuid(tableUuid);
    assertThat(rows).hasSize(2);
    TableMetricsRow existing =
        rows.stream()
            .filter(r -> OperationType.TABLE_STATS_COLLECTION.name().equals(r.getSource()))
            .findFirst()
            .orElseThrow();
    assertThat(existing.getValue()).isEqualTo(1000.0);
    assertThat(existing.getObservedAt()).isEqualTo(earlier);
    assertThat(existing.getJobId()).isEqualTo("real-job");

    TableMetricsRow seeded =
        rows.stream()
            .filter(r -> OperationType.ORPHAN_FILES_DELETION.name().equals(r.getSource()))
            .findFirst()
            .orElseThrow();
    assertThat(seeded.getValue()).isNull();
    assertThat(seeded.getObservedAt()).isEqualTo(later);
    assertThat(seeded.getJobId()).isNull();
  }
}
