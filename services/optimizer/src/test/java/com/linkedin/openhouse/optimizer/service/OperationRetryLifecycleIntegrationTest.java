package com.linkedin.openhouse.optimizer.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.tuple;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;

import com.linkedin.openhouse.optimizer.analyzer.AnalyzeRequest;
import com.linkedin.openhouse.optimizer.analyzer.AnalyzerRunner;
import com.linkedin.openhouse.optimizer.db.OperationStatus;
import com.linkedin.openhouse.optimizer.db.OperationType;
import com.linkedin.openhouse.optimizer.db.TableOperationsRow;
import com.linkedin.openhouse.optimizer.db.TableStatsRow;
import com.linkedin.openhouse.optimizer.metrics.OperationEventSink;
import com.linkedin.openhouse.optimizer.metrics.TableMetricsSink;
import com.linkedin.openhouse.optimizer.model.HistoryStatusDto;
import com.linkedin.openhouse.optimizer.model.MetricDto;
import com.linkedin.openhouse.optimizer.model.OperationEventDto;
import com.linkedin.openhouse.optimizer.model.OperationStatusDto;
import com.linkedin.openhouse.optimizer.model.OperationTypeDto;
import com.linkedin.openhouse.optimizer.model.TableOperationDto;
import com.linkedin.openhouse.optimizer.repository.TableMetricsRepository;
import com.linkedin.openhouse.optimizer.repository.TableOperationsRepository;
import com.linkedin.openhouse.optimizer.repository.TableStatsRepository;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.data.domain.Pageable;
import org.springframework.test.context.TestPropertySource;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Exercise retry decisions against MySQL by aging the claim or opening its persisted retry gate.
 */
@SpringBootTest
@TestPropertySource(
    locations = "classpath:optimizer-mysql-testcontainers.properties",
    properties = {
      "analyzer.stats.enabled=true",
      "stats.success-retry-hours=24",
      "stats.failure-retry-hours=1",
      "stats.stale-timeout-hours=3",
      "stats.failure-streak-threshold=3",
      "stats.failure-backoff-max-hours=21"
    })
@Transactional
class OperationRetryLifecycleIntegrationTest {

  private static final Duration SUCCESS_CADENCE = Duration.ofHours(24);
  private static final Duration FLAT_FAILURE_RETRY = Duration.ofHours(1);

  @Autowired AnalyzerRunner analyzerRunner;
  @Autowired OptimizerDataService service;
  @Autowired TableOperationsRepository operationsRepository;
  @Autowired TableStatsRepository statsRepository;
  @Autowired TableMetricsRepository metricsRepository;
  @Autowired TransactionTemplate transactions;
  @MockBean OperationEventSink operationSink;
  @MockBean TableMetricsSink metricsSink;

  private String databaseName;
  private String tableUuid;

  @BeforeEach
  void seedOptedInTable() {
    tableUuid = UUID.randomUUID().toString();
    databaseName = "lifecycle_" + tableUuid.substring(0, 8);
    statsRepository.save(
        TableStatsRow.builder()
            .tableUuid(tableUuid)
            .databaseName(databaseName)
            .tableName("tbl")
            .tableProperties(Map.of("maintenance.optimizer.stats.enabled", "true"))
            .updatedAt(Instant.now())
            .build());
  }

  @Test
  @Transactional(propagation = Propagation.NOT_SUPPORTED)
  void rolledBackExpiryIsSilentAndLateResultsKeepTheirAttemptIdentity() {
    try {
      TableOperationDto first =
          launchNextAttempt("job-1", Instant.now().minus(Duration.ofHours(4)));
      transactions.executeWithoutResult(
          tx -> {
            analyze();
            assertThat(operation(first.getId()).getNextEligibleAt()).isNotNull();
            tx.setRollbackOnly();
          });
      assertThat(operation(first.getId()).getNextEligibleAt()).isNull();
      verifyNoInteractions(operationSink);

      analyze();
      analyze();
      passRetryGate(first.getId());
      TableOperationDto second = launchNextAttempt("job-2", Instant.now());
      service.updateOperation(first.getId(), HistoryStatusDto.FAILED, "late");
      service.updateOperation(first.getId(), HistoryStatusDto.SUCCESS, null);
      service.updateOperation(second.getId(), HistoryStatusDto.SUCCESS, null);

      ArgumentCaptor<List<OperationEventDto>> batches = ArgumentCaptor.forClass(List.class);
      verify(operationSink, times(3)).publish(batches.capture());
      assertThat(batches.getAllValues().stream().flatMap(List::stream).collect(Collectors.toList()))
          .extracting(
              OperationEventDto::getOperationId,
              OperationEventDto::getAttempts,
              OperationEventDto::getEventType)
          .containsExactly(
              tuple(first.getId(), 1, OperationEventDto.EventType.TIMED_OUT),
              tuple(first.getId(), 1, OperationEventDto.EventType.FAILED),
              tuple(second.getId(), 2, OperationEventDto.EventType.SUCCEEDED));
    } finally {
      service.deleteTableData(tableUuid);
    }
  }

  @Test
  @Transactional(propagation = Propagation.NOT_SUPPORTED)
  void failingSinksDoNotLoseTheResultRetryGateOrMetric() {
    try {
      TableOperationDto op = launchNextAttempt("job-1", Instant.now());
      doThrow(new IllegalStateException("operation sink offline"))
          .when(operationSink)
          .publish(anyList());
      doThrow(new IllegalStateException("metrics sink offline"))
          .when(metricsSink)
          .publish(anyList());
      MetricDto observation =
          MetricDto.builder().metric("due_at").unit("epoch_ms").value(0.0).build();
      Instant completedAt =
          service
              .updateOperation(
                  op.getId(), HistoryStatusDto.FAILED, "worker error", List.of(observation))
              .orElseThrow()
              .getCompletedAt();

      verify(operationSink).publish(anyList());
      verify(metricsSink, timeout(5000)).publish(anyList());
      TableOperationDto stored = operation(op.getId());
      assertThat(stored.getOutcome()).isEqualTo(HistoryStatusDto.FAILED);
      assertThat(stored.getFailureReason()).isEqualTo("worker error");
      assertThat(stored.getNextEligibleAt()).isEqualTo(completedAt.plus(FLAT_FAILURE_RETRY));
      assertThat(metricsRepository.findByTableUuid(tableUuid))
          .singleElement()
          .satisfies(
              metric -> {
                assertThat(metric.getObservedAt()).isEqualTo(completedAt);
                assertThat(metric.getValue()).isZero();
              });
      analyze();
      assertThat(operations()).hasSize(1);
    } finally {
      service.deleteTableData(tableUuid);
    }
  }

  @Test
  void repeatedFailures_gateEachRetryAndBackOffUntilCapped() {
    Duration[] expectedBackoff = {
      FLAT_FAILURE_RETRY,
      FLAT_FAILURE_RETRY,
      Duration.ofHours(4),
      Duration.ofHours(8),
      Duration.ofHours(16),
      Duration.ofHours(21)
    };

    for (int attempt = 1; attempt <= expectedBackoff.length; attempt++) {
      TableOperationDto op = launchNextAttempt("job-" + attempt, Instant.now());
      assertThat(op.getAttempts()).isEqualTo(attempt);

      service.updateOperation(op.getId(), HistoryStatusDto.FAILED, "boom " + attempt);

      TableOperationDto failed = operation(op.getId());
      assertThat(failed.getOutcome()).isEqualTo(HistoryStatusDto.FAILED);
      assertThat(failed.getFailureReason()).isEqualTo("boom " + attempt);
      assertThat(Duration.between(failed.getCompletedAt(), failed.getNextEligibleAt()))
          .isEqualTo(expectedBackoff[attempt - 1]);

      analyze();
      assertThat(operations()).hasSize(attempt);
      assertThat(operation(op.getId()).getNextEligibleAt()).isEqualTo(failed.getNextEligibleAt());

      passRetryGate(op.getId());
    }
  }

  @Test
  void lateCompletionOfOlderAttempt_doesNotChangeCurrentAttempt() {
    // Attempt 1 has a job id but never reports; the analyzer expires it past the stale timeout.
    TableOperationDto first = launchNextAttempt("job-1", Instant.now().minus(Duration.ofHours(4)));
    analyze();
    TableOperationDto expired = operation(first.getId());
    assertThat(expired.getOutcome()).isNull();
    assertThat(expired.getNextEligibleAt()).isAfter(Instant.now());
    assertThat(operations()).hasSize(1);
    passRetryGate(first.getId());

    TableOperationDto second = launchNextAttempt("job-2", Instant.now());
    assertThat(second.getAttempts()).isEqualTo(2);

    // The first job finally reports success. It settles only its own row.
    assertThat(service.updateOperation(first.getId(), HistoryStatusDto.SUCCESS, null)).isPresent();
    assertThat(operation(first.getId()).getOutcome()).isEqualTo(HistoryStatusDto.SUCCESS);

    TableOperationDto current = operation(second.getId());
    assertThat(current.getOutcome()).isNull();
    assertThat(current.getCompletedAt()).isNull();
    assertThat(current.getNextEligibleAt()).isNull();
    assertThat(current.getAttempts()).isEqualTo(2);
    analyze();
    assertThat(operations()).hasSize(2);

    // The current attempt still fails on its own cadence, and the old success did not reset it.
    service.updateOperation(second.getId(), HistoryStatusDto.FAILED, "boom");
    TableOperationDto failed = operation(second.getId());
    assertThat(Duration.between(failed.getCompletedAt(), failed.getNextEligibleAt()))
        .isEqualTo(FLAT_FAILURE_RETRY);
    passRetryGate(second.getId());
    assertThat(launchNextAttempt("job-3", Instant.now()).getAttempts()).isEqualTo(3);
  }

  @Test
  void success_gatesOnSuccessCadenceAndResetsAttempts() {
    for (int attempt = 1; attempt <= 3; attempt++) {
      TableOperationDto op = launchNextAttempt("job-" + attempt, Instant.now());
      service.updateOperation(op.getId(), HistoryStatusDto.FAILED, "boom");
      passRetryGate(op.getId());
    }
    TableOperationDto fourth = launchNextAttempt("job-4", Instant.now());
    assertThat(fourth.getAttempts()).isEqualTo(4);

    service.updateOperation(fourth.getId(), HistoryStatusDto.SUCCESS, null);

    TableOperationDto succeeded = operation(fourth.getId());
    assertThat(succeeded.getOutcome()).isEqualTo(HistoryStatusDto.SUCCESS);
    assertThat(succeeded.getFailureReason()).isNull();
    assertThat(Duration.between(succeeded.getCompletedAt(), succeeded.getNextEligibleAt()))
        .isEqualTo(SUCCESS_CADENCE);
    analyze();
    assertThat(operations()).hasSize(4);

    passRetryGate(fourth.getId());
    TableOperationDto next = launchNextAttempt("job-5", Instant.now());
    assertThat(next.getAttempts()).isEqualTo(1);

    // A failure after the reset backs off from the flat interval again, not from the old streak.
    service.updateOperation(next.getId(), HistoryStatusDto.FAILED, "boom");
    TableOperationDto failed = operation(next.getId());
    assertThat(Duration.between(failed.getCompletedAt(), failed.getNextEligibleAt()))
        .isEqualTo(FLAT_FAILURE_RETRY);
  }

  @Test
  void claimWithoutJobId_isLeftAloneUntilLaunchDeadline() {
    TableOperationDto claimed = launchNextAttempt(null, Instant.now().minus(Duration.ofMinutes(1)));

    analyze();

    TableOperationDto unchanged = operation(claimed.getId());
    assertThat(unchanged.getStatus()).isEqualTo(OperationStatusDto.SCHEDULED);
    assertThat(unchanged.getNextEligibleAt()).isNull();
    assertThat(operations()).hasSize(1);
  }

  @Test
  void claimWithoutJobId_expiresIntoBackoffThatGrowsWithAttempts() {
    Duration[] expectedBackoff = {FLAT_FAILURE_RETRY, FLAT_FAILURE_RETRY, Duration.ofHours(4)};

    for (int attempt = 1; attempt <= expectedBackoff.length; attempt++) {
      TableOperationDto claimed =
          launchNextAttempt(null, Instant.now().minus(Duration.ofMinutes(6)));
      assertThat(claimed.getAttempts()).isEqualTo(attempt);

      Instant before = Instant.now();
      analyze();
      Instant after = Instant.now();

      TableOperationDto expired = operation(claimed.getId());
      assertThat(expired.getOutcome()).isNull();
      assertThat(expired.getCompletedAt()).isNull();
      assertThat(expired.getNextEligibleAt())
          .isBetween(
              before.plus(expectedBackoff[attempt - 1]).minusNanos(1_000),
              after.plus(expectedBackoff[attempt - 1]).plusNanos(1_000));
      assertThat(operations()).hasSize(attempt);

      // A repeat pass neither creates a retry before the gate nor extends the recorded backoff.
      analyze();
      assertThat(operation(claimed.getId()).getNextEligibleAt())
          .isEqualTo(expired.getNextEligibleAt());
      assertThat(operations()).hasSize(attempt);

      passRetryGate(claimed.getId());
    }
  }

  /** Runs the analyzer, then claims the PENDING retry it created the way the scheduler does. */
  private TableOperationDto launchNextAttempt(String jobId, Instant scheduledAt) {
    int before = operations().size();
    analyze();
    assertThat(operations()).hasSize(before + 1);
    TableOperationDto pending = latestOperation();
    assertThat(pending.getStatus()).isEqualTo(OperationStatusDto.PENDING);

    assertThat(
            operationsRepository.updateBatch(
                List.of(pending.getId()),
                OperationStatus.PENDING,
                OperationStatus.SCHEDULED,
                Optional.of(scheduledAt),
                Optional.ofNullable(jobId)))
        .isEqualTo(1);
    return operation(pending.getId());
  }

  private void analyze() {
    analyzerRunner.analyze(
        AnalyzeRequest.builder()
            .operationTypes(Set.of(OperationTypeDto.TABLE_STATS_COLLECTION))
            .databaseName(databaseName)
            .tableUuid(tableUuid)
            .build());
  }

  /** Stands in for elapsed time: the persisted retry gate is already open. */
  private void passRetryGate(String id) {
    TableOperationsRow row = operationsRepository.findById(id).orElseThrow();
    operationsRepository.saveAndFlush(
        row.toBuilder().nextEligibleAt(Instant.now().minusSeconds(1)).build());
  }

  private TableOperationDto operation(String id) {
    return service.getTableOperation(id).orElseThrow();
  }

  private TableOperationDto latestOperation() {
    return operations().stream().reduce(TableOperationDto::mostRecent).orElseThrow();
  }

  private List<TableOperationDto> operations() {
    return operationsRepository
        .find(
            Optional.of(OperationType.TABLE_STATS_COLLECTION),
            Optional.empty(),
            Optional.of(tableUuid),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Pageable.unpaged())
        .stream()
        .map(TableOperationDto::fromRow)
        .collect(Collectors.toList());
  }
}
