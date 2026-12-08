package com.linkedin.openhouse.optimizer.repository;

import static org.assertj.core.api.Assertions.assertThat;

import com.linkedin.openhouse.optimizer.db.ObservationUnit;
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
  void saveAndUpsert_overwritesLatestPerTableOperationAndMetric() {
    String tableUuid = UUID.randomUUID().toString();
    Instant firstAt = Instant.parse("2026-12-08T00:00:00Z");
    Instant secondAt = Instant.parse("2026-12-08T01:00:00Z");

    repository.save(
        TableObservationsRow.builder()
            .tableUuid(tableUuid)
            .operationType(OperationType.ORPHAN_FILES_DELETION)
            .metric("overdue_time")
            .databaseName("db1")
            .tableName("tbl1")
            .value(7_200_000.0)
            .unit(ObservationUnit.MS)
            .observedAt(firstAt)
            .jobId("job-1")
            .build());

    repository.save(
        TableObservationsRow.builder()
            .tableUuid(tableUuid)
            .operationType(OperationType.ORPHAN_FILES_DELETION)
            .metric("overdue_time")
            .databaseName("db1")
            .tableName("tbl1")
            .value(0.0)
            .unit(ObservationUnit.MS)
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
                .operationType(OperationType.ORPHAN_FILES_DELETION)
                .metric("overdue_time")
                .databaseName("db1")
                .tableName("tbl1")
                .value(null)
                .unit(ObservationUnit.MS)
                .observedAt(now)
                .build(),
            TableObservationsRow.builder()
                .tableUuid(tableUuid)
                .operationType(OperationType.ORPHAN_FILES_DELETION)
                .metric("overdue_bytes")
                .databaseName("db1")
                .tableName("tbl1")
                .value(1024.0)
                .unit(ObservationUnit.BYTES)
                .observedAt(now)
                .build()));

    Optional<TableObservationsRow> timeRow =
        repository.findById(
            new TableObservationId(tableUuid, OperationType.ORPHAN_FILES_DELETION, "overdue_time"));
    assertThat(timeRow).isPresent();
    assertThat(timeRow.get().getValue()).isNull();

    assertThat(
            repository.findByTableUuidAndOperationType(
                tableUuid, OperationType.ORPHAN_FILES_DELETION))
        .hasSize(2);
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
                .operationType(OperationType.TABLE_STATS_COLLECTION)
                .metric("overdue_time")
                .databaseName("db1")
                .tableName("dropped")
                .value(0.0)
                .unit(ObservationUnit.MS)
                .observedAt(now)
                .build(),
            TableObservationsRow.builder()
                .tableUuid(kept)
                .operationType(OperationType.TABLE_STATS_COLLECTION)
                .metric("overdue_time")
                .databaseName("db1")
                .tableName("kept")
                .value(0.0)
                .unit(ObservationUnit.MS)
                .observedAt(now)
                .build()));

    int deleted = repository.deleteByTableUuid(dropped);

    assertThat(deleted).isEqualTo(1);
    assertThat(repository.findByTableUuid(dropped)).isEmpty();
    assertThat(repository.findByTableUuid(kept)).hasSize(1);
  }
}
