package com.linkedin.openhouse.optimizer.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.linkedin.openhouse.optimizer.analyzer.AnalyzerRunner;
import com.linkedin.openhouse.optimizer.db.TableMetricsRow;
import com.linkedin.openhouse.optimizer.db.TableOperationsRow;
import com.linkedin.openhouse.optimizer.db.TableStatsHistoryRow;
import com.linkedin.openhouse.optimizer.metrics.OperationEventPublisher;
import com.linkedin.openhouse.optimizer.model.HistoryStatusDto;
import com.linkedin.openhouse.optimizer.model.MetricDto;
import com.linkedin.openhouse.optimizer.model.OperationEventDto;
import com.linkedin.openhouse.optimizer.model.OperationStatusDto;
import com.linkedin.openhouse.optimizer.model.OperationTypeDto;
import com.linkedin.openhouse.optimizer.model.TableOperationsHistoryDto;
import com.linkedin.openhouse.optimizer.model.TableStatsDto;
import com.linkedin.openhouse.optimizer.repository.TableMetricsRepository;
import com.linkedin.openhouse.optimizer.repository.TableOperationsHistoryRepository;
import com.linkedin.openhouse.optimizer.repository.TableOperationsRepository;
import com.linkedin.openhouse.optimizer.repository.TableStatsHistoryRepository;
import com.linkedin.openhouse.optimizer.repository.TableStatsRepository;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.data.domain.PageRequest;
import org.springframework.test.context.TestPropertySource;
import org.springframework.transaction.annotation.Transactional;

@SpringBootTest
@TestPropertySource(locations = "classpath:optimizer-mysql-testcontainers.properties")
@Transactional
class OptimizerDataServiceImplTest {

  @Autowired OptimizerDataService service;
  @Autowired TableOperationsRepository operationsRepository;
  @Autowired TableStatsRepository statsRepository;
  @Autowired TableStatsHistoryRepository statsHistoryRepository;
  @Autowired TableOperationsHistoryRepository operationsHistoryRepository;
  @Autowired TableMetricsRepository healthRepository;

  // Replace the real analyzer so the trigger is observable and no analysis runs during these tests.
  @MockBean AnalyzerRunner analyzerRunner;
  @MockBean OperationEventPublisher operationEventPublisher;

  // --- updateOperation ---

  @Test
  void completeOperation_writesHistoryFromOperationRow() {
    String operationId = UUID.randomUUID().toString();
    String tableUuid = UUID.randomUUID().toString();
    operationsRepository.save(
        TableOperationsRow.builder()
            .id(operationId)
            .tableUuid(tableUuid)
            .databaseName("db1")
            .tableName("tbl1")
            .operationType(com.linkedin.openhouse.optimizer.db.OperationType.ORPHAN_FILES_DELETION)
            .status(com.linkedin.openhouse.optimizer.db.OperationStatus.SCHEDULED)
            .createdAt(Instant.now())
            .scheduledAt(Instant.now())
            .jobId("spark-job-123")
            .build());

    Optional<TableOperationsHistoryDto> result =
        service.updateOperation(operationId, HistoryStatusDto.SUCCESS, null);

    assertThat(result).isPresent();
    assertThat(result.get().getStatus()).isEqualTo(HistoryStatusDto.SUCCESS);
    assertThat(result.get().getTableUuid()).isEqualTo(tableUuid);
    assertThat(result.get().getOperationType()).isEqualTo(OperationTypeDto.ORPHAN_FILES_DELETION);
    assertThat(result.get().getDatabaseName()).isEqualTo("db1");
    assertThat(result.get().getCompletedAt()).isNotNull();
  }

  @Test
  void completeOperation_notFound_returnsEmpty() {
    Optional<TableOperationsHistoryDto> result =
        service.updateOperation(UUID.randomUUID().toString(), HistoryStatusDto.FAILED, "boom");

    assertThat(result).isEmpty();
  }

  @Test
  void completeOperation_failed_persistsFailureReason() {
    String operationId = UUID.randomUUID().toString();
    String tableUuid = UUID.randomUUID().toString();
    operationsRepository.save(
        TableOperationsRow.builder()
            .id(operationId)
            .tableUuid(tableUuid)
            .databaseName("db1")
            .tableName("tbl1")
            .operationType(com.linkedin.openhouse.optimizer.db.OperationType.TABLE_STATS_COLLECTION)
            .status(com.linkedin.openhouse.optimizer.db.OperationStatus.SCHEDULED)
            .createdAt(Instant.now())
            .scheduledAt(Instant.now())
            .jobId("spark-job-456")
            .build());

    Optional<TableOperationsHistoryDto> result =
        service.updateOperation(
            operationId, HistoryStatusDto.FAILED, "OutOfMemoryError: Java heap space");

    assertThat(result).isPresent();
    assertThat(result.get().getStatus()).isEqualTo(HistoryStatusDto.FAILED);
    assertThat(result.get().getFailureReason()).isEqualTo("OutOfMemoryError: Java heap space");
  }

  @Test
  void completeOperation_failed_truncatesOverlongFailureReason() {
    String operationId = UUID.randomUUID().toString();
    operationsRepository.save(
        TableOperationsRow.builder()
            .id(operationId)
            .tableUuid(UUID.randomUUID().toString())
            .databaseName("db1")
            .tableName("tbl1")
            .operationType(com.linkedin.openhouse.optimizer.db.OperationType.TABLE_STATS_COLLECTION)
            .status(com.linkedin.openhouse.optimizer.db.OperationStatus.SCHEDULED)
            .createdAt(Instant.now())
            .scheduledAt(Instant.now())
            .jobId("spark-job-789")
            .build());
    String overlong =
        "x"
            .repeat(
                com.linkedin.openhouse.optimizer.db.TableOperationsHistoryRow
                        .FAILURE_REASON_MAX_LENGTH
                    + 500);

    Optional<TableOperationsHistoryDto> result =
        service.updateOperation(operationId, HistoryStatusDto.FAILED, overlong);

    assertThat(result).isPresent();
    assertThat(result.get().getFailureReason())
        .hasSize(
            com.linkedin.openhouse.optimizer.db.TableOperationsHistoryRow
                .FAILURE_REASON_MAX_LENGTH);
  }

  @Test
  void completeOperation_success_ignoresFailureReason() {
    String operationId = UUID.randomUUID().toString();
    operationsRepository.save(
        TableOperationsRow.builder()
            .id(operationId)
            .tableUuid(UUID.randomUUID().toString())
            .databaseName("db1")
            .tableName("tbl1")
            .operationType(com.linkedin.openhouse.optimizer.db.OperationType.TABLE_STATS_COLLECTION)
            .status(com.linkedin.openhouse.optimizer.db.OperationStatus.SCHEDULED)
            .createdAt(Instant.now())
            .scheduledAt(Instant.now())
            .build());

    Optional<TableOperationsHistoryDto> result =
        service.updateOperation(operationId, HistoryStatusDto.SUCCESS, "should be ignored");

    assertThat(result).isPresent();
    assertThat(result.get().getFailureReason()).isNull();
  }

  @Test
  void completeOperation_success_writesNextEligibleAtFromAnalyzerSuccessCadence() {
    String operationId = UUID.randomUUID().toString();
    operationsRepository.save(
        TableOperationsRow.builder()
            .id(operationId)
            .tableUuid(UUID.randomUUID().toString())
            .databaseName("db1")
            .tableName("tbl1")
            .operationType(com.linkedin.openhouse.optimizer.db.OperationType.ORPHAN_FILES_DELETION)
            .status(com.linkedin.openhouse.optimizer.db.OperationStatus.SCHEDULED)
            .createdAt(Instant.now())
            .scheduledAt(Instant.now())
            .attempts(4)
            .build());
    Instant nextEligible = Instant.now().plus(24, ChronoUnit.HOURS).truncatedTo(ChronoUnit.MICROS);
    // succeeded=true and the op's attempt count are forwarded so the analyzer applies the success
    // cadence; the resulting instant is written on the operation row.
    when(analyzerRunner.nextEligibleAt(
            eq(OperationTypeDto.ORPHAN_FILES_DELETION), any(Instant.class), eq(true), eq(4)))
        .thenReturn(Optional.of(nextEligible));

    service.updateOperation(operationId, HistoryStatusDto.SUCCESS, null);

    TableOperationsRow updated = operationsRepository.findById(operationId).orElseThrow();
    assertThat(updated.getNextEligibleAt()).isEqualTo(nextEligible);
  }

  @Test
  void completeOperation_failed_writesNextEligibleAtFromAnalyzerFailureBackoff() {
    String operationId = UUID.randomUUID().toString();
    operationsRepository.save(
        TableOperationsRow.builder()
            .id(operationId)
            .tableUuid(UUID.randomUUID().toString())
            .databaseName("db1")
            .tableName("tbl1")
            .operationType(com.linkedin.openhouse.optimizer.db.OperationType.TABLE_STATS_COLLECTION)
            .status(com.linkedin.openhouse.optimizer.db.OperationStatus.SCHEDULED)
            .createdAt(Instant.now())
            .scheduledAt(Instant.now())
            .attempts(3)
            .build());
    Instant nextEligible = Instant.now().plus(2, ChronoUnit.HOURS).truncatedTo(ChronoUnit.MICROS);
    // succeeded=false routes through the failure backoff; the reported failure now retries at the
    // written time rather than waiting out the stale-timeout.
    when(analyzerRunner.nextEligibleAt(
            eq(OperationTypeDto.TABLE_STATS_COLLECTION), any(Instant.class), eq(false), eq(3)))
        .thenReturn(Optional.of(nextEligible));

    service.updateOperation(operationId, HistoryStatusDto.FAILED, "boom");

    TableOperationsRow updated = operationsRepository.findById(operationId).orElseThrow();
    assertThat(updated.getNextEligibleAt()).isEqualTo(nextEligible);
  }

  @Test
  void completeOperation_analyzerReturnsEmpty_leavesNextEligibleAtUnset() {
    String operationId = UUID.randomUUID().toString();
    operationsRepository.save(
        TableOperationsRow.builder()
            .id(operationId)
            .tableUuid(UUID.randomUUID().toString())
            .databaseName("db1")
            .tableName("tbl1")
            .operationType(com.linkedin.openhouse.optimizer.db.OperationType.TABLE_STATS_COLLECTION)
            .status(com.linkedin.openhouse.optimizer.db.OperationStatus.SCHEDULED)
            .createdAt(Instant.now())
            .scheduledAt(Instant.now())
            .build());
    // No analyzer handles the type (empty) → nothing is written; the row's next_eligible_at stays
    // null.
    when(analyzerRunner.nextEligibleAt(any(), any(Instant.class), eq(true), eq(0)))
        .thenReturn(Optional.empty());

    service.updateOperation(operationId, HistoryStatusDto.SUCCESS, null);

    TableOperationsRow updated = operationsRepository.findById(operationId).orElseThrow();
    assertThat(updated.getNextEligibleAt()).isNull();
  }

  // --- upsertTableStats ---

  @Test
  void upsertTableStats_createsNewRow() {
    String tableUuid = UUID.randomUUID().toString();
    TableStatsDto input =
        TableStatsDto.builder()
            .tableUuid(tableUuid)
            .databaseName("db1")
            .tableName("tbl1")
            .tableProperties(Map.of("maintenance.optimizer.ofd.enabled", "true"))
            .snapshot(TableStatsDto.SnapshotMetrics.builder().tableSizeBytes(1024L).build())
            .build();

    TableStatsDto result = service.upsertTableStats(input);

    assertThat(result.getTableUuid()).isEqualTo(tableUuid);
    assertThat(result.getDatabaseName()).isEqualTo("db1");
    assertThat(result.getSnapshot().getTableSizeBytes()).isEqualTo(1024L);
    assertThat(result.getTableProperties())
        .containsEntry("maintenance.optimizer.ofd.enabled", "true");
    assertThat(result.getUpdatedAt()).isNotNull();
    assertThat(statsRepository.findById(tableUuid)).isPresent();
  }

  @Test
  void upsertTableStats_triggersCommitDrivenAnalysis() {
    String tableUuid = UUID.randomUUID().toString();
    TableStatsDto input =
        TableStatsDto.builder()
            .tableUuid(tableUuid)
            .databaseName("db1")
            .tableName("tbl1")
            .snapshot(TableStatsDto.SnapshotMetrics.builder().tableSizeBytes(1L).build())
            .build();

    service.upsertTableStats(input);

    // Trigger is fire-and-forget on a bounded-elastic worker; await the async invocation. The
    // analyzer receives an AnalyzeRequest carrying the in-memory table (no table_stats re-read).
    verify(analyzerRunner, timeout(5000))
        .analyze(
            argThat(
                req ->
                    req.getTable()
                        .map(
                            t ->
                                tableUuid.equals(t.getTableUuid())
                                    && "db1".equals(t.getDatabaseName())
                                    && "tbl1".equals(t.getTableId()))
                        .orElse(false)));
  }

  @Test
  void upsertTableStats_updatesExistingRow_andAppendsHistory() {
    String tableUuid = UUID.randomUUID().toString();
    TableStatsDto first =
        TableStatsDto.builder()
            .tableUuid(tableUuid)
            .databaseName("db1")
            .tableName("tbl1")
            .snapshot(TableStatsDto.SnapshotMetrics.builder().tableSizeBytes(100L).build())
            .delta(
                TableStatsDto.CommitDelta.builder().numFilesAdded(5L).numFilesDeleted(1L).build())
            .build();
    TableStatsDto second =
        TableStatsDto.builder()
            .tableUuid(tableUuid)
            .databaseName("db1")
            .tableName("tbl1")
            .snapshot(TableStatsDto.SnapshotMetrics.builder().tableSizeBytes(200L).build())
            .delta(
                TableStatsDto.CommitDelta.builder().numFilesAdded(3L).numFilesDeleted(0L).build())
            .build();

    service.upsertTableStats(first);
    TableStatsDto result = service.upsertTableStats(second);

    assertThat(result.getSnapshot().getTableSizeBytes()).isEqualTo(200L);
    assertThat(statsRepository.findAll()).hasSize(1);

    List<TableStatsHistoryRow> history =
        statsHistoryRepository.find(tableUuid, Optional.empty(), PageRequest.of(0, 100));
    assertThat(history).hasSize(2);
    assertThat(history.get(0).getDelta().getNumFilesAdded()).isEqualTo(3L);
    assertThat(history.get(1).getDelta().getNumFilesAdded()).isEqualTo(5L);
  }

  // --- list filters touch the operations enum mapping path ---

  @Test
  void listTableOperations_filtersByOperationTypeAndStatus() {
    String pendingId = UUID.randomUUID().toString();
    String scheduledId = UUID.randomUUID().toString();
    operationsRepository.save(
        TableOperationsRow.builder()
            .id(pendingId)
            .tableUuid(UUID.randomUUID().toString())
            .databaseName("db1")
            .tableName("tbl1")
            .operationType(com.linkedin.openhouse.optimizer.db.OperationType.ORPHAN_FILES_DELETION)
            .status(com.linkedin.openhouse.optimizer.db.OperationStatus.PENDING)
            .createdAt(Instant.now())
            .build());
    operationsRepository.save(
        TableOperationsRow.builder()
            .id(scheduledId)
            .tableUuid(UUID.randomUUID().toString())
            .databaseName("db1")
            .tableName("tbl2")
            .operationType(com.linkedin.openhouse.optimizer.db.OperationType.ORPHAN_FILES_DELETION)
            .status(com.linkedin.openhouse.optimizer.db.OperationStatus.SCHEDULED)
            .createdAt(Instant.now())
            .build());

    assertThat(
            service.listTableOperations(
                Optional.of(OperationTypeDto.ORPHAN_FILES_DELETION),
                Optional.of(OperationStatusDto.PENDING),
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                100))
        .extracting(op -> op.getId())
        .containsExactly(pendingId);
  }

  // --- deleteTableData ---

  @Test
  void deleteTableData_removesCurrentState_keepsHistory() {
    String tableUuid = UUID.randomUUID().toString();
    statsRepository.save(
        TableStatsDto.builder()
            .tableUuid(tableUuid)
            .databaseName("db1")
            .tableName("tbl1")
            .updatedAt(Instant.now())
            .snapshot(TableStatsDto.SnapshotMetrics.builder().tableSizeBytes(1L).build())
            .build()
            .toRow());
    statsHistoryRepository.save(
        TableStatsHistoryRow.builder()
            .id(UUID.randomUUID().toString())
            .tableUuid(tableUuid)
            .databaseName("db1")
            .tableName("tbl1")
            .recordedAt(Instant.now())
            .build());
    operationsRepository.save(
        TableOperationsRow.builder()
            .id(UUID.randomUUID().toString())
            .tableUuid(tableUuid)
            .databaseName("db1")
            .tableName("tbl1")
            .operationType(com.linkedin.openhouse.optimizer.db.OperationType.ORPHAN_FILES_DELETION)
            .status(com.linkedin.openhouse.optimizer.db.OperationStatus.PENDING)
            .createdAt(Instant.now())
            .build());
    operationsHistoryRepository.save(
        TableOperationsHistoryDto.builder()
            .id(UUID.randomUUID().toString())
            .tableUuid(tableUuid)
            .databaseName("db1")
            .tableName("tbl1")
            .operationType(OperationTypeDto.ORPHAN_FILES_DELETION)
            .status(HistoryStatusDto.SUCCESS)
            .completedAt(Instant.now())
            .build()
            .toRow());

    service.deleteTableData(tableUuid);

    // Current state is gone, so the dropped table is no longer analyzed or scheduled.
    assertThat(statsRepository.findById(tableUuid)).isEmpty();
    assertThat(
            service.listTableOperations(
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                Optional.of(tableUuid),
                100))
        .isEmpty();
    // History is kept (it ages out by TTL and stays available for historical/offline use).
    assertThat(statsHistoryRepository.find(tableUuid, Optional.empty(), PageRequest.of(0, 10)))
        .hasSize(1);
    assertThat(operationsHistoryRepository.find(tableUuid, PageRequest.of(0, 10))).hasSize(1);
  }

  @Test
  void deleteTableData_isIdempotentWhenNoRows() {
    assertThat(service.getTableStats(UUID.randomUUID().toString())).isEmpty();
    // No rows for this UUID; delete must be a safe no-op (no exception).
    service.deleteTableData(UUID.randomUUID().toString());
  }

  @Test
  void updateOperation_publishesAndUpsertsEnrichedTableMetrics() {
    String op1 = UUID.randomUUID().toString();
    String op2 = UUID.randomUUID().toString();
    String tableUuid = UUID.randomUUID().toString();
    operationsRepository.save(
        TableOperationsRow.builder()
            .id(op1)
            .tableUuid(tableUuid)
            .databaseName("db1")
            .tableName("tbl1")
            .operationType(com.linkedin.openhouse.optimizer.db.OperationType.ORPHAN_FILES_DELETION)
            .status(com.linkedin.openhouse.optimizer.db.OperationStatus.SCHEDULED)
            .createdAt(Instant.now())
            .scheduledAt(Instant.now())
            .jobId("spark-job-1")
            .build());

    Instant obsTime1 = Instant.parse("2026-12-08T01:00:00Z");
    service.updateOperation(
        op1,
        HistoryStatusDto.SUCCESS,
        null,
        List.of(
            MetricDto.builder()
                .metric("due_at")
                .value(1_700_000_000_000.0)
                .unit("epoch_ms")
                .observedAt(obsTime1)
                .build(),
            MetricDto.builder().metric("due_bytes").value(2048.0).unit("bytes").build()));

    List<TableMetricsRow> afterFirst = healthRepository.findByTableUuid(tableUuid);
    assertThat(afterFirst).hasSize(2);
    TableMetricsRow dueAt =
        afterFirst.stream().filter(r -> "due_at".equals(r.getMetric())).findFirst().orElseThrow();
    assertThat(dueAt.getDatabaseName()).isEqualTo("db1");
    assertThat(dueAt.getTableName()).isEqualTo("tbl1");
    assertThat(dueAt.getSource())
        .isEqualTo(com.linkedin.openhouse.optimizer.db.OperationType.ORPHAN_FILES_DELETION.name());
    assertThat(dueAt.getValue()).isEqualTo(1_700_000_000_000.0);
    assertThat(dueAt.getUnit()).isEqualTo("epoch_ms");
    assertThat(dueAt.getObservedAt()).isEqualTo(obsTime1);
    assertThat(dueAt.getJobId()).isEqualTo("spark-job-1");

    TableMetricsRow dueBytes =
        afterFirst.stream()
            .filter(r -> "due_bytes".equals(r.getMetric()))
            .findFirst()
            .orElseThrow();
    assertThat(dueBytes.getObservedAt())
        .isEqualTo(operationsHistoryRepository.findById(op1).orElseThrow().getCompletedAt());
    assertThat(dueBytes.getValue()).isEqualTo(2048.0);

    // Second callback upserts latest value in place for the same (tableUuid, operationType,
    // metric).
    operationsRepository.save(
        TableOperationsRow.builder()
            .id(op2)
            .tableUuid(tableUuid)
            .databaseName("db1")
            .tableName("tbl1")
            .operationType(com.linkedin.openhouse.optimizer.db.OperationType.ORPHAN_FILES_DELETION)
            .status(com.linkedin.openhouse.optimizer.db.OperationStatus.SCHEDULED)
            .createdAt(Instant.now())
            .scheduledAt(Instant.now())
            .jobId("spark-job-2")
            .build());
    service.updateOperation(
        op2,
        HistoryStatusDto.SUCCESS,
        null,
        List.of(MetricDto.builder().metric("due_at").value(null).unit("epoch_ms").build()));

    List<TableMetricsRow> afterSecond = healthRepository.findByTableUuid(tableUuid);
    assertThat(afterSecond).hasSize(2);
    TableMetricsRow updatedTime =
        afterSecond.stream().filter(r -> "due_at".equals(r.getMetric())).findFirst().orElseThrow();
    assertThat(updatedTime.getValue()).isNull();
    assertThat(updatedTime.getJobId()).isEqualTo("spark-job-2");

    // Dropping the table deletes current observations too.
    service.deleteTableData(tableUuid);
    assertThat(healthRepository.findByTableUuid(tableUuid)).isEmpty();
  }

  @Test
  void updateOperation_publishesFailureEventWithTruncatedStackTrace() {
    String opId = UUID.randomUUID().toString();
    String tableUuid = UUID.randomUUID().toString();
    operationsRepository.save(
        TableOperationsRow.builder()
            .id(opId)
            .tableUuid(tableUuid)
            .databaseName("db1")
            .tableName("tbl1")
            .operationType(com.linkedin.openhouse.optimizer.db.OperationType.ORPHAN_FILES_DELETION)
            .status(com.linkedin.openhouse.optimizer.db.OperationStatus.SCHEDULED)
            .createdAt(Instant.now())
            .scheduledAt(Instant.now())
            .jobId("spark-job-fail")
            .attempts(2)
            .build());

    String longTrace = "at com.example.Foo.bar(Foo.java:1)\n".repeat(300);
    service.updateOperation(
        opId,
        HistoryStatusDto.FAILED,
        "java.lang.RuntimeException: boom",
        longTrace,
        List.of(
            MetricDto.builder().metric("run.wall_time_ms").value(1500.0).unit("ms").build(),
            MetricDto.builder().metric("run.est_mb_sec").value(4096.0).unit("mb_sec").build()));

    assertThat(healthRepository.findByTableUuid(tableUuid)).isEmpty();
    verify(operationEventPublisher)
        .publish(
            argThat(
                (OperationEventDto e) ->
                    e != null
                        && opId.equals(e.getOperationId())
                        && tableUuid.equals(e.getTableUuid())
                        && e.getEventType() == OperationEventDto.EventType.FAILED
                        && "spark-job-fail".equals(e.getJobId())
                        && e.getAttempts() == 2
                        && "java.lang.RuntimeException: boom".equals(e.getFailureReason())
                        && e.getFailureStackTrace() != null
                        && e.getFailureStackTrace().length()
                            == OptimizerDataServiceImpl.MAX_FAILURE_STACK_TRACE_LENGTH
                        && e.getRunMetrics() != null
                        && Double.valueOf(1500.0).equals(e.getRunMetrics().get("wall_time_ms"))
                        && Double.valueOf(4096.0).equals(e.getRunMetrics().get("est_mb_sec"))));
  }
}
