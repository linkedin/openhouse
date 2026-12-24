package com.linkedin.openhouse.optimizer.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.linkedin.openhouse.optimizer.analyzer.AnalyzerRunner;
import com.linkedin.openhouse.optimizer.db.HistoryStatus;
import com.linkedin.openhouse.optimizer.db.TableMetricsRow;
import com.linkedin.openhouse.optimizer.db.TableOperationsRow;
import com.linkedin.openhouse.optimizer.db.TableStatsHistoryRow;
import com.linkedin.openhouse.optimizer.metrics.OperationEventPublisher;
import com.linkedin.openhouse.optimizer.metrics.TableMetricsPublisher;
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
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.mockito.ArgumentCaptor;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.data.domain.PageRequest;
import org.springframework.test.context.TestPropertySource;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionTemplate;

@SpringBootTest
@TestPropertySource(locations = "classpath:optimizer-mysql-testcontainers.properties")
@Transactional
class OptimizerDataServiceImplTest {

  @Autowired OptimizerDataService service;
  @Autowired TableOperationsRepository operationsRepository;
  @Autowired TableStatsRepository statsRepository;
  @Autowired TableStatsHistoryRepository statsHistoryRepository;
  @Autowired TableOperationsHistoryRepository operationsHistoryRepository;
  @Autowired TableMetricsRepository metricsRepository;
  @Autowired TransactionTemplate transactionTemplate;

  // Replace the real analyzer so the trigger is observable and no analysis runs during these tests.
  @MockBean AnalyzerRunner analyzerRunner;
  @MockBean TableMetricsPublisher tableMetricsPublisher;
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
    assertThat(service.updateOperation(operationId, HistoryStatusDto.FAILED, "late"))
        .isEqualTo(result);
    assertThat(service.getHistory(tableUuid, 10)).containsExactly(result.orElseThrow());
    assertThat(operationsRepository.findById(operationId).map(TableOperationsHistoryDto::fromRow))
        .isEqualTo(result);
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
    String overlong = "x".repeat(TableOperationsRow.FAILURE_REASON_MAX_LENGTH + 500);

    Optional<TableOperationsHistoryDto> result =
        service.updateOperation(operationId, HistoryStatusDto.FAILED, overlong);

    assertThat(result).isPresent();
    assertThat(result.get().getFailureReason())
        .hasSize(TableOperationsRow.FAILURE_REASON_MAX_LENGTH);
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
    // Without a registered analyzer the result still supplies the inputs for a later cadence check.
    when(analyzerRunner.nextEligibleAt(any(), any(Instant.class), eq(true), eq(0)))
        .thenReturn(Optional.empty());

    service.updateOperation(operationId, HistoryStatusDto.SUCCESS, null);

    TableOperationsRow updated = operationsRepository.findById(operationId).orElseThrow();
    assertThat(updated.getNextEligibleAt()).isNull();
    assertThat(updated.getOutcome()).isEqualTo(HistoryStatus.SUCCESS);
    assertThat(updated.getCompletedAt()).isNotNull();
  }

  @Test
  void legacyResultAndCallbackShareTheSameAttempt() {
    String id = UUID.randomUUID().toString();
    String tableUuid = UUID.randomUUID().toString();
    Instant completedAt = Instant.parse("2026-12-01T10:00:00.123456Z");
    operationsRepository.save(
        TableOperationsRow.builder()
            .id(id)
            .tableUuid(tableUuid)
            .databaseName("db1")
            .tableName("tbl1")
            .operationType(com.linkedin.openhouse.optimizer.db.OperationType.TABLE_STATS_COLLECTION)
            .status(com.linkedin.openhouse.optimizer.db.OperationStatus.SCHEDULED)
            .createdAt(completedAt.minusSeconds(60))
            .attempts(1)
            .build());
    TableOperationsHistoryDto first =
        TableOperationsHistoryDto.builder()
            .id(id)
            .tableUuid(tableUuid)
            .databaseName("db1")
            .tableName("tbl1")
            .operationType(OperationTypeDto.TABLE_STATS_COLLECTION)
            .status(HistoryStatusDto.FAILED)
            .completedAt(completedAt)
            .failureReason("boom")
            .build();
    Instant retryAt = completedAt.plusSeconds(3600);
    when(analyzerRunner.nextEligibleAt(
            OperationTypeDto.TABLE_STATS_COLLECTION, completedAt, false, 1))
        .thenReturn(Optional.of(retryAt));

    assertThat(service.appendHistory(first)).isEqualTo(first);
    assertThat(service.updateOperation(id, HistoryStatusDto.SUCCESS, null)).contains(first);
    assertThat(service.getHistory(tableUuid, 10)).containsExactly(first);
    TableOperationsRow stored = operationsRepository.findById(id).orElseThrow();
    assertThat(stored.getNextEligibleAt()).isEqualTo(retryAt);
    assertThat(stored.getOutcome()).isEqualTo(HistoryStatus.FAILED);
    assertThat(stored.getCompletedAt()).isEqualTo(completedAt);
    assertThat(stored.getFailureReason()).isEqualTo("boom");
  }

  @Test
  void legacyHistorySurvivesWithoutARetainedOperation() {
    String tableUuid = UUID.randomUUID().toString();
    TableOperationsHistoryDto history =
        TableOperationsHistoryDto.builder()
            .id(UUID.randomUUID().toString())
            .tableUuid(tableUuid)
            .databaseName("db1")
            .tableName("tbl1")
            .operationType(OperationTypeDto.TABLE_STATS_COLLECTION)
            .status(HistoryStatusDto.SUCCESS)
            .completedAt(Instant.parse("2026-12-01T10:00:00Z"))
            .build();

    assertThat(service.appendHistory(history)).isEqualTo(history);
    assertThat(service.appendHistory(history.toBuilder().status(HistoryStatusDto.FAILED).build()))
        .isEqualTo(history);
    assertThat(service.getHistory(tableUuid, 10)).containsExactly(history);
    assertThat(operationsRepository.findById(history.getId())).isEmpty();
  }

  private TableOperationsRow scheduledOperation() {
    return operationsRepository.save(
        TableOperationsRow.builder()
            .id(UUID.randomUUID().toString())
            .tableUuid(UUID.randomUUID().toString())
            .databaseName("db1")
            .tableName("tbl1")
            .operationType(com.linkedin.openhouse.optimizer.db.OperationType.TABLE_STATS_COLLECTION)
            .status(com.linkedin.openhouse.optimizer.db.OperationStatus.SCHEDULED)
            .createdAt(Instant.now())
            .scheduledAt(Instant.now())
            .jobId("spark-job")
            .attempts(1)
            .build());
  }

  private void deleteOperation(TableOperationsRow row) {
    operationsHistoryRepository
        .findById(row.getId())
        .ifPresent(operationsHistoryRepository::delete);
    service.deleteTableData(row.getTableUuid());
  }

  private static MetricDto dueBytes(double value) {
    return MetricDto.builder().metric("due_bytes").value(value).unit("bytes").build();
  }

  @Test
  void onlyOneExpiryWinsEvenWhenTheAnalyzerHadNoRetryTimeForACompletion() {
    TableOperationsRow completed = scheduledOperation();
    TableOperationsRow expired = scheduledOperation();
    service.updateOperation(completed.getId(), HistoryStatusDto.SUCCESS, null);
    Instant retry = Instant.now().plusSeconds(3600);
    assertThat(
            operationsRepository.recordExpiry(
                completed.getId(), completed.getScheduledAt(), completed.getJobId(), retry))
        .isZero();
    assertThat(
            operationsRepository.recordExpiry(
                expired.getId(), expired.getScheduledAt(), expired.getJobId(), retry))
        .isOne();
    assertThat(
            operationsRepository.recordExpiry(
                expired.getId(),
                expired.getScheduledAt(),
                expired.getJobId(),
                retry.plusSeconds(60)))
        .isZero();
  }

  @Test
  @Transactional(propagation = Propagation.NOT_SUPPORTED)
  void replayInCallerTransactionPreservesThePendingCommit() {
    TableOperationsRow row = scheduledOperation();
    try {
      TableOperationsHistoryDto first =
          transactionTemplate.execute(
              tx -> {
                TableOperationsHistoryDto result =
                    service
                        .updateOperation(
                            row.getId(), HistoryStatusDto.FAILED, "first", List.of(dueBytes(42)))
                        .orElseThrow();
                assertThat(service.updateOperation(row.getId(), HistoryStatusDto.SUCCESS, null))
                    .contains(result);
                verify(tableMetricsPublisher, never()).publish(any());
                verify(operationEventPublisher, never()).publish(any(OperationEventDto.class));
                return result;
              });

      assertThat(service.getHistory(row.getTableUuid(), 10)).containsExactly(first);
      verify(tableMetricsPublisher).publish(any());
      verify(operationEventPublisher).publish(any(OperationEventDto.class));
    } finally {
      deleteOperation(row);
    }
  }

  @Test
  @Transactional(propagation = Propagation.NOT_SUPPORTED)
  void callbackAfterHistoryPostReturnsOriginalResultWithoutPublishingMetrics() {
    TableOperationsRow row = scheduledOperation();
    try {
      TableOperationsHistoryDto first =
          service.appendHistory(
              TableOperationsHistoryDto.builder()
                  .id(row.getId())
                  .tableUuid(row.getTableUuid())
                  .databaseName(row.getDatabaseName())
                  .tableName(row.getTableName())
                  .operationType(OperationTypeDto.TABLE_STATS_COLLECTION)
                  .status(HistoryStatusDto.FAILED)
                  .failureReason("boom")
                  .build());

      assertThat(
              service.updateOperation(
                  row.getId(), HistoryStatusDto.SUCCESS, null, List.of(dueBytes(0))))
          .contains(first);
      assertThat(service.getHistory(row.getTableUuid(), 10)).containsExactly(first);
      assertThat(metricsRepository.findByTableUuid(row.getTableUuid())).isEmpty();
      verify(tableMetricsPublisher, never()).publish(any());
    } finally {
      deleteOperation(row);
    }
  }

  @Test
  @Transactional(propagation = Propagation.NOT_SUPPORTED)
  void replayPreservesFirstResultRetryTimeAndMetrics() {
    TableOperationsRow row = scheduledOperation();
    Instant retryAt = Instant.now().plus(1, ChronoUnit.HOURS).truncatedTo(ChronoUnit.MICROS);
    when(analyzerRunner.nextEligibleAt(any(), any(), eq(false), eq(1)))
        .thenReturn(Optional.of(retryAt));
    when(analyzerRunner.nextEligibleAt(any(), any(), eq(true), eq(1)))
        .thenReturn(Optional.of(retryAt.plus(1, ChronoUnit.DAYS)));
    try {
      String id = row.getId();
      List<MetricDto> metrics = List.of(dueBytes(42));
      TableOperationsHistoryDto first =
          service.updateOperation(id, HistoryStatusDto.FAILED, "boom", metrics).orElseThrow();
      assertThat(service.updateOperation(id, HistoryStatusDto.FAILED, "boom", metrics))
          .contains(first);
      assertThat(service.updateOperation(id, HistoryStatusDto.SUCCESS, null, List.of(dueBytes(0))))
          .contains(first);
      assertThat(service.appendHistory(first.toBuilder().status(HistoryStatusDto.SUCCESS).build()))
          .isEqualTo(first);
      assertThat(service.getHistory(row.getTableUuid(), 10)).containsExactly(first);
      assertThat(operationsRepository.findById(id).map(TableOperationsHistoryDto::fromRow))
          .contains(first);
      // Retiring an archive row must not allow another completion or another event.
      operationsHistoryRepository.deleteById(id);
      assertThat(service.updateOperation(id, HistoryStatusDto.SUCCESS, null, List.of(dueBytes(0))))
          .contains(first);
      assertThat(service.getHistory(row.getTableUuid(), 10)).isEmpty();
      assertThat(operationsRepository.findById(id).orElseThrow().getNextEligibleAt())
          .isEqualTo(retryAt);
      assertThat(metricsRepository.findByTableUuid(row.getTableUuid()))
          .singleElement()
          .satisfies(
              metric -> {
                assertThat(metric.getValue()).isEqualTo(42.0);
                assertThat(metric.getObservedAt()).isEqualTo(first.getCompletedAt());
              });
      verify(tableMetricsPublisher).publish(any());
      verify(operationEventPublisher).publish(any(OperationEventDto.class));
    } finally {
      deleteOperation(row);
    }
  }

  @ParameterizedTest
  @EnumSource(HistoryStatusDto.class)
  @Transactional(propagation = Propagation.NOT_SUPPORTED)
  void concurrentCallbacksPublishOnlyTheWinningResult(HistoryStatusDto otherStatus)
      throws Exception {
    TableOperationsRow row = scheduledOperation();
    ExecutorService workers = Executors.newFixedThreadPool(2);
    CyclicBarrier start = new CyclicBarrier(2);
    try {
      Future<TableOperationsHistoryDto> success =
          workers.submit(
              () -> {
                start.await(10, TimeUnit.SECONDS);
                return service
                    .updateOperation(
                        row.getId(), HistoryStatusDto.SUCCESS, null, List.of(dueBytes(0)))
                    .orElseThrow();
              });
      Future<TableOperationsHistoryDto> other =
          workers.submit(
              () -> {
                start.await(10, TimeUnit.SECONDS);
                return service
                    .updateOperation(
                        row.getId(),
                        otherStatus,
                        otherStatus == HistoryStatusDto.SUCCESS ? null : "boom",
                        List.of(dueBytes(otherStatus == HistoryStatusDto.SUCCESS ? 0 : 42)))
                    .orElseThrow();
              });
      TableOperationsHistoryDto winner = success.get(20, TimeUnit.SECONDS);
      assertThat(other.get(20, TimeUnit.SECONDS)).isEqualTo(winner);
      assertThat(service.getHistory(row.getTableUuid(), 10)).containsExactly(winner);
      assertThat(operationsRepository.findById(row.getId()).map(TableOperationsHistoryDto::fromRow))
          .contains(winner);
      double expectedBytes = winner.getStatus() == HistoryStatusDto.SUCCESS ? 0.0 : 42.0;
      assertThat(metricsRepository.findByTableUuid(row.getTableUuid()))
          .extracting(TableMetricsRow::getValue)
          .containsExactly(expectedBytes);
      verify(tableMetricsPublisher).publish(any());
      ArgumentCaptor<OperationEventDto> event = ArgumentCaptor.forClass(OperationEventDto.class);
      verify(operationEventPublisher).publish(event.capture());
      assertThat(event.getValue().getOperationId()).isEqualTo(row.getId());
      assertThat(event.getValue().getEventTime()).isEqualTo(winner.getCompletedAt());
      assertThat(event.getValue().getFailureReason()).isEqualTo(winner.getFailureReason());
      assertThat(event.getValue().getEventType())
          .isEqualTo(
              winner.getStatus() == HistoryStatusDto.SUCCESS
                  ? OperationEventDto.EventType.SUCCEEDED
                  : OperationEventDto.EventType.FAILED);
    } finally {
      workers.shutdownNow();
      workers.awaitTermination(10, TimeUnit.SECONDS);
      deleteOperation(row);
    }
  }

  @Test
  @Transactional(propagation = Propagation.NOT_SUPPORTED)
  void failedMetricWriteRollsBackCompletionAndAllowsRetry() {
    TableOperationsRow row = scheduledOperation();
    when(analyzerRunner.nextEligibleAt(any(), any(), eq(true), eq(1)))
        .thenReturn(Optional.of(Instant.now().plus(1, ChronoUnit.DAYS)));
    try {
      // Bypass HTTP validation to exercise a real MySQL error after recording the outcome.
      MetricDto invalid = dueBytes(42).toBuilder().unit("x".repeat(17)).build();
      assertThatThrownBy(
              () ->
                  service.updateOperation(
                      row.getId(), HistoryStatusDto.SUCCESS, null, List.of(invalid)))
          .isInstanceOf(DataIntegrityViolationException.class);
      assertThat(service.getHistory(row.getTableUuid(), 10)).isEmpty();
      TableOperationsRow rolledBack = operationsRepository.findById(row.getId()).orElseThrow();
      assertThat(rolledBack.getOutcome()).isNull();
      assertThat(rolledBack.getCompletedAt()).isNull();
      assertThat(rolledBack.getNextEligibleAt()).isNull();
      assertThat(metricsRepository.findByTableUuid(row.getTableUuid())).isEmpty();
      verify(tableMetricsPublisher, never()).publish(any());
      verify(operationEventPublisher, never()).publish(any(OperationEventDto.class));

      service.updateOperation(row.getId(), HistoryStatusDto.SUCCESS, null, List.of(dueBytes(42)));
      assertThat(service.getHistory(row.getTableUuid(), 10))
          .extracting(TableOperationsHistoryDto::getStatus)
          .containsExactly(HistoryStatusDto.SUCCESS);
      assertThat(operationsRepository.findById(row.getId()).orElseThrow().getOutcome())
          .isEqualTo(HistoryStatus.SUCCESS);
      assertThat(metricsRepository.findByTableUuid(row.getTableUuid()))
          .extracting(TableMetricsRow::getValue)
          .containsExactly(42.0);
      verify(tableMetricsPublisher).publish(any());
      verify(operationEventPublisher).publish(any(OperationEventDto.class));
    } finally {
      deleteOperation(row);
    }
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
  void updateOperation_dropsRegisteredSeriesWithWrongUnitButKeepsOtherMetrics() {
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
            .jobId("spark-job-units")
            .build());

    Optional<TableOperationsHistoryDto> result =
        service.updateOperation(
            opId,
            HistoryStatusDto.SUCCESS,
            null,
            List.of(
                // Registered series with a seconds timestamp and a non-byte unit: rejected.
                MetricDto.builder().metric("due_at").value(1.7e9).unit("epoch_s").build(),
                MetricDto.builder().metric("due_bytes").value(1.0).unit("kb").build(),
                // Unregistered metric names keep producer-defined units.
                MetricDto.builder().metric("custom_latency").value(3.0).unit("seconds").build()));

    assertThat(result).isPresent();
    assertThat(result.get().getStatus()).isEqualTo(HistoryStatusDto.SUCCESS);
    List<TableMetricsRow> stored = metricsRepository.findByTableUuid(tableUuid);
    assertThat(stored).hasSize(1);
    assertThat(stored.get(0).getMetric()).isEqualTo("custom_latency");
    assertThat(stored.get(0).getUnit()).isEqualTo("seconds");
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

    List<TableMetricsRow> afterFirst = metricsRepository.findByTableUuid(tableUuid);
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

    List<TableMetricsRow> afterSecond = metricsRepository.findByTableUuid(tableUuid);
    assertThat(afterSecond).hasSize(2);
    TableMetricsRow updatedTime =
        afterSecond.stream().filter(r -> "due_at".equals(r.getMetric())).findFirst().orElseThrow();
    assertThat(updatedTime.getValue()).isNull();
    assertThat(updatedTime.getJobId()).isEqualTo("spark-job-2");

    // Dropping the table deletes current observations too.
    service.deleteTableData(tableUuid);
    assertThat(metricsRepository.findByTableUuid(tableUuid)).isEmpty();
  }

  @Test
  @Transactional(propagation = Propagation.NOT_SUPPORTED)
  void updateOperation_publishesToExternalSinksOnlyAfterCommit() {
    clearInvocations(tableMetricsPublisher, operationEventPublisher);
    String tableUuid = UUID.randomUUID().toString();
    String opId = UUID.randomUUID().toString();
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
            .jobId("spark-job-tx")
            .build());
    List<MetricDto> metrics =
        List.of(MetricDto.builder().metric("due_bytes").value(512.0).unit("bytes").build());
    try {
      // Rolled-back outer transaction must NOT publish to external sinks.
      transactionTemplate.executeWithoutResult(
          tx -> {
            service.updateOperation(opId, HistoryStatusDto.SUCCESS, null, metrics);
            tx.setRollbackOnly();
          });
      verify(tableMetricsPublisher, never()).publish(any());
      assertThat(service.getHistory(tableUuid, 10)).isEmpty();
      assertThat(operationsRepository.findById(opId).orElseThrow().getOutcome()).isNull();
      assertThat(metricsRepository.findByTableUuid(tableUuid)).isEmpty();
      verify(operationEventPublisher, never()).publish(any(OperationEventDto.class));

      // Committed transaction DOES publish to external sinks.
      service.updateOperation(opId, HistoryStatusDto.SUCCESS, null, metrics);
      verify(tableMetricsPublisher).publish(any());
      verify(operationEventPublisher).publish(any(OperationEventDto.class));
    } finally {
      operationsHistoryRepository.findById(opId).ifPresent(operationsHistoryRepository::delete);
      service.deleteTableData(tableUuid);
    }
  }

  @Test
  @Transactional(propagation = Propagation.NOT_SUPPORTED)
  void updateOperation_publishesFailureEventWithTruncatedStackTrace() {
    clearInvocations(operationEventPublisher);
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
    try {
      String longTrace = "at com.example.Foo.bar(Foo.java:1)\n".repeat(300);
      service.updateOperation(
          opId,
          HistoryStatusDto.FAILED,
          "java.lang.RuntimeException: boom",
          longTrace,
          List.of(
              MetricDto.builder().metric("run.wall_time_ms").value(1500.0).unit("ms").build(),
              MetricDto.builder().metric("run.est_mb_sec").value(4096.0).unit("mb_sec").build()));

      assertThat(metricsRepository.findByTableUuid(tableUuid)).isEmpty();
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
    } finally {
      operationsHistoryRepository.findById(opId).ifPresent(operationsHistoryRepository::delete);
      service.deleteTableData(tableUuid);
    }
  }

  @Test
  void upsertTableStats_seedsMetricsOnFirstRegistrationAndPreservesWorkerObservations() {
    String tableUuid = UUID.randomUUID().toString();
    TableStatsDto first =
        service.upsertTableStats(
            TableStatsDto.builder()
                .tableUuid(tableUuid)
                .databaseName("db1")
                .tableName("tbl_seed")
                .build());

    List<TableMetricsRow> seeded = metricsRepository.findByTableUuid(tableUuid);
    assertThat(seeded).hasSize(3);
    assertThat(seeded)
        .allSatisfy(
            r -> {
              assertThat(r.getValue()).isNull();
              assertThat(r.getJobId()).isNull();
              assertThat(r.getObservedAt()).isEqualTo(first.getUpdatedAt());
              assertThat(r.getDatabaseName()).isEqualTo("db1");
              assertThat(r.getTableName()).isEqualTo("tbl_seed");
            });

    // Simulate a real worker observation overwriting one seeded row.
    Instant workerObservedAt = first.getUpdatedAt().plusSeconds(60);
    metricsRepository.upsertAll(
        List.of(
            TableMetricsRow.builder()
                .tableUuid(tableUuid)
                .source(
                    com.linkedin.openhouse.optimizer.db.OperationType.TABLE_STATS_COLLECTION.name())
                .metric("due_at")
                .databaseName("db1")
                .tableName("tbl_seed")
                .value(12345.0)
                .unit("epoch_ms")
                .observedAt(workerObservedAt)
                .jobId("worker-job-1")
                .build()));

    // Subsequent commit must NOT overwrite the real worker observation.
    service.upsertTableStats(
        TableStatsDto.builder()
            .tableUuid(tableUuid)
            .databaseName("db1")
            .tableName("tbl_seed")
            .build());

    TableMetricsRow statsRow =
        metricsRepository.findByTableUuid(tableUuid).stream()
            .filter(
                r ->
                    com.linkedin.openhouse.optimizer.db.OperationType.TABLE_STATS_COLLECTION
                        .name()
                        .equals(r.getSource()))
            .findFirst()
            .orElseThrow();
    assertThat(statsRow.getValue()).isEqualTo(12345.0);
    assertThat(statsRow.getJobId()).isEqualTo("worker-job-1");
    assertThat(statsRow.getObservedAt()).isEqualTo(workerObservedAt);

    // Drop cleans up seeded + observed rows.
    service.deleteTableData(tableUuid);
    assertThat(metricsRepository.findByTableUuid(tableUuid)).isEmpty();
  }
}
