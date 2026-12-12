package com.linkedin.openhouse.optimizer.repository;

import static org.assertj.core.api.Assertions.assertThat;

import com.linkedin.openhouse.optimizer.db.OperationType;
import com.linkedin.openhouse.optimizer.db.TableObservationId;
import com.linkedin.openhouse.optimizer.db.TableObservationsRow;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.TestPropertySource;
import org.springframework.transaction.annotation.Transactional;

@SpringBootTest
@TestPropertySource(locations = "classpath:optimizer-mysql-testcontainers.properties")
@Transactional
class TableObservationsRepositoryTest {

  @Autowired TableObservationsRepository repository;

  @Test
  void saveAndUpsert_overwritesLatestPerTableScopeAndMetric() {
    String tableUuid = UUID.randomUUID().toString();
    Instant firstAt = Instant.parse("2026-12-08T00:00:00Z");
    Instant secondAt = Instant.parse("2026-12-08T01:00:00Z");

    repository.save(
        TableObservationsRow.builder()
            .tableUuid(tableUuid)
            .scope(OperationType.ORPHAN_FILES_DELETION.name())
            .metric("overdue_time")
            .databaseName("db1")
            .tableName("tbl1")
            .value(7_200_000.0)
            .unit("ms")
            .observedAt(firstAt)
            .jobId("job-1")
            .build());

    repository.save(
        TableObservationsRow.builder()
            .tableUuid(tableUuid)
            .scope(OperationType.ORPHAN_FILES_DELETION.name())
            .metric("overdue_time")
            .databaseName("db1")
            .tableName("tbl1")
            .value(0.0)
            .unit("ms")
            .observedAt(secondAt)
            .jobId("job-2")
            .build());

    List<TableObservationsRow> rows = repository.findByTableUuid(tableUuid);
    assertThat(rows).hasSize(1);
    assertThat(rows.get(0).getValue()).isEqualTo(0.0);
    assertThat(rows.get(0).getObservedAt()).isEqualTo(secondAt);
    assertThat(rows.get(0).getJobId()).isEqualTo("job-2");
  }

  @Test
  void saveMultipleMetricsAndNullValue_persistsDistinctRows() {
    String tableUuid = UUID.randomUUID().toString();
    Instant now = Instant.parse("2026-12-08T02:00:00Z");

    repository.saveAll(
        List.of(
            TableObservationsRow.builder()
                .tableUuid(tableUuid)
                .scope(OperationType.ORPHAN_FILES_DELETION.name())
                .metric("overdue_time")
                .databaseName("db1")
                .tableName("tbl1")
                .value(null)
                .unit("ms")
                .observedAt(now)
                .build(),
            TableObservationsRow.builder()
                .tableUuid(tableUuid)
                .scope(OperationType.ORPHAN_FILES_DELETION.name())
                .metric("overdue_bytes")
                .databaseName("db1")
                .tableName("tbl1")
                .value(1024.0)
                .unit("bytes")
                .observedAt(now)
                .build(),
            TableObservationsRow.builder()
                .tableUuid(tableUuid)
                .scope("CLIENT_QUERY")
                .metric("scan_efficiency_ratio")
                .databaseName("db1")
                .tableName("tbl1")
                .value(0.85)
                .unit("ratio")
                .observedAt(now)
                .build()));

    Optional<TableObservationsRow> timeRow =
        repository.findById(
            new TableObservationId(
                tableUuid, OperationType.ORPHAN_FILES_DELETION.name(), "overdue_time"));
    assertThat(timeRow).isPresent();
    assertThat(timeRow.get().getValue()).isNull();

    assertThat(
            repository.findByTableUuidAndScope(
                tableUuid, OperationType.ORPHAN_FILES_DELETION.name()))
        .hasSize(2);
    assertThat(repository.findByTableUuidAndScope(tableUuid, "CLIENT_QUERY")).hasSize(1);
    assertThat(repository.findByTableUuid(tableUuid)).hasSize(3);
  }

  @Test
  void deleteByTableUuid_removesOnlyThatTablesRows() {
    String dropped = UUID.randomUUID().toString();
    String kept = UUID.randomUUID().toString();
    Instant now = Instant.parse("2026-12-08T03:00:00Z");

    repository.saveAll(
        List.of(
            TableObservationsRow.builder()
                .tableUuid(dropped)
                .scope(OperationType.TABLE_STATS_COLLECTION.name())
                .metric("overdue_time")
                .databaseName("db1")
                .tableName("dropped")
                .value(0.0)
                .unit("ms")
                .observedAt(now)
                .build(),
            TableObservationsRow.builder()
                .tableUuid(kept)
                .scope(OperationType.TABLE_STATS_COLLECTION.name())
                .metric("overdue_time")
                .databaseName("db1")
                .tableName("kept")
                .value(0.0)
                .unit("ms")
                .observedAt(now)
                .build()));

    int deleted = repository.deleteByTableUuid(dropped);

    assertThat(deleted).isEqualTo(1);
    assertThat(repository.findByTableUuid(dropped)).isEmpty();
    assertThat(repository.findByTableUuid(kept)).hasSize(1);
  }
}
