package com.linkedin.openhouse.optimizer.analyzer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.linkedin.openhouse.optimizer.db.HistoryStatus;
import com.linkedin.openhouse.optimizer.db.TableOperationsRow;
import com.linkedin.openhouse.optimizer.db.TableStatsRow;
import com.linkedin.openhouse.optimizer.model.OperationEventDto;
import com.linkedin.openhouse.optimizer.model.OperationTypeDto;
import com.linkedin.openhouse.optimizer.model.TableDto;
import com.linkedin.openhouse.optimizer.model.TableOperationDto;
import com.linkedin.openhouse.optimizer.repository.TableOperationsRepository;
import com.linkedin.openhouse.optimizer.repository.TableStatsRepository;
import java.time.Instant;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.context.ApplicationEventPublisher;

@ExtendWith(MockitoExtension.class)
class AnalyzerRunnerTest {

  private static final OperationTypeDto OFD_TYPE = OperationTypeDto.ORPHAN_FILES_DELETION;
  private static final com.linkedin.openhouse.optimizer.db.OperationType OFD_DB =
      com.linkedin.openhouse.optimizer.db.OperationType.ORPHAN_FILES_DELETION;
  private static final String DB = "db1";

  @Mock private TableStatsRepository statsRepo;
  @Mock private TableOperationsRepository operationsRepo;
  @Mock private OperationAnalyzer analyzer;
  @Mock private ApplicationEventPublisher eventPublisher;

  private AnalyzerRunner runner;

  @BeforeEach
  void setUp() {
    runner =
        new AnalyzerRunner(
            List.of(analyzer), statsRepo, operationsRepo, eventPublisher, "test-cluster");
    // Lenient: the triggersOnCommit pre-filter can short-circuit analyzeTable before the type is
    // read (see analyzeTable_skipsLoadAndSave_whenNoAnalyzerTriggersOnCommit).
    lenient().when(analyzer.getOperationType()).thenReturn(OFD_TYPE);
    // Only the full-scan entry point resolves databases; analyzeTable passes the db through.
    lenient().when(statsRepo.findDistinctDatabaseNames()).thenReturn(List.of(DB));
  }

  @Test
  void analyzeTable_usesInMemoryStats_insertsPendingOp_withoutReadingTableStats() {
    TableDto table =
        TableDto.builder().tableUuid("uuid-1").databaseName(DB).tableId("tbl1").build();

    when(operationsRepo.find(
            eq(Optional.empty()),
            eq(Optional.empty()),
            eq(Optional.of("uuid-1")),
            eq(Optional.of(DB)),
            eq(Optional.of("tbl1")),
            eq(Optional.empty()),
            eq(Optional.empty()),
            any()))
        .thenReturn(Collections.emptyList());
    when(analyzer.triggersOnCommit(table)).thenReturn(true);
    when(analyzer.isEnabled(table)).thenReturn(true);
    when(analyzer.shouldSchedule(table, Optional.empty())).thenReturn(true);

    runner.analyze(AnalyzeRequest.builder().table(table).build());

    ArgumentCaptor<TableOperationsRow> captor = ArgumentCaptor.forClass(TableOperationsRow.class);
    verify(operationsRepo).save(captor.capture());
    TableOperationsRow saved = captor.getValue();
    assertThat(saved.getTableUuid()).isEqualTo("uuid-1");
    assertThat(saved.getTableName()).isEqualTo("tbl1");
    assertThat(saved.getOperationType()).isEqualTo(OFD_DB);
    assertThat(saved.getStatus())
        .isEqualTo(com.linkedin.openhouse.optimizer.db.OperationStatus.PENDING);
    // The point of the in-memory path: the commit-driven trigger never re-reads table_stats.
    verify(statsRepo, never()).find(any(), any(), any(), any());
  }

  @Test
  void analyzeTable_skipsMaintenanceAnalyzer_forReplicaTable() {
    // Replica tables are maintained by their primary; a mutating op (OFD) must not be scheduled
    // even though it is opted-in and triggered. runsOnReplica() defaults to false on the mock.
    TableDto replica =
        TableDto.builder()
            .tableUuid("uuid-1")
            .databaseName(DB)
            .tableId("tbl1")
            .tableProperties(java.util.Map.of(TableDto.TABLE_TYPE_PROPERTY, "REPLICA_TABLE"))
            .build();
    when(operationsRepo.find(
            eq(Optional.empty()),
            eq(Optional.empty()),
            eq(Optional.of("uuid-1")),
            eq(Optional.of(DB)),
            eq(Optional.of("tbl1")),
            eq(Optional.empty()),
            eq(Optional.empty()),
            any()))
        .thenReturn(Collections.emptyList());
    when(analyzer.triggersOnCommit(replica)).thenReturn(true);

    runner.analyze(AnalyzeRequest.builder().table(replica).build());

    // Skipped before isEnabled/shouldSchedule are consulted, and nothing is scheduled.
    verify(analyzer, never()).isEnabled(any());
    verify(analyzer, never()).shouldSchedule(any(), any());
    verify(operationsRepo, never()).save(any());
  }

  @Test
  void analyzeTable_runsReadOnlyAnalyzer_forReplicaTable() {
    // A read-only op (e.g. stats collection) opts in via runsOnReplica()=true, so a replica still
    // gets it scheduled.
    TableDto replica =
        TableDto.builder()
            .tableUuid("uuid-1")
            .databaseName(DB)
            .tableId("tbl1")
            .tableProperties(java.util.Map.of(TableDto.TABLE_TYPE_PROPERTY, "REPLICA_TABLE"))
            .build();
    when(operationsRepo.find(
            eq(Optional.empty()),
            eq(Optional.empty()),
            eq(Optional.of("uuid-1")),
            eq(Optional.of(DB)),
            eq(Optional.of("tbl1")),
            eq(Optional.empty()),
            eq(Optional.empty()),
            any()))
        .thenReturn(Collections.emptyList());
    when(analyzer.triggersOnCommit(replica)).thenReturn(true);
    when(analyzer.runsOnReplica()).thenReturn(true);
    when(analyzer.isEnabled(replica)).thenReturn(true);
    when(analyzer.shouldSchedule(replica, Optional.empty())).thenReturn(true);

    runner.analyze(AnalyzeRequest.builder().table(replica).build());

    verify(operationsRepo).save(any(TableOperationsRow.class));
  }

  @Test
  void analyzeTable_skipsLoadAndSave_whenNoAnalyzerTriggersOnCommit() {
    TableDto table =
        TableDto.builder().tableUuid("uuid-1").databaseName(DB).tableId("tbl1").build();
    when(analyzer.triggersOnCommit(table)).thenReturn(false);

    runner.analyze(AnalyzeRequest.builder().table(table).build());

    // Pre-filter short-circuits before any DB load or save.
    verify(operationsRepo, never()).find(any(), any(), any(), any(), any(), any(), any(), any());
    verify(operationsRepo, never()).save(any());
  }

  @Test
  void analyzeTable_retriesFailedAttemptUsingItsOwnCount() {
    TableDto table =
        TableDto.builder().tableUuid("uuid-1").databaseName(DB).tableId("tbl1").build();
    TableOperationsRow failed =
        submittedOpRow("failed", Instant.now().minusSeconds(20_000))
            .toBuilder()
            .outcome(HistoryStatus.FAILED)
            .completedAt(Instant.now().minusSeconds(18_000))
            .attempts(3)
            .build();
    when(operationsRepo.find(
            any(), any(), eq(Optional.of("uuid-1")), any(), any(), any(), any(), any()))
        .thenReturn(List.of(failed));
    when(analyzer.triggersOnCommit(table)).thenReturn(true);
    when(analyzer.isEnabled(table)).thenReturn(true);
    when(analyzer.shouldSchedule(table, Optional.of(TableOperationDto.fromRow(failed))))
        .thenReturn(true);

    runner.analyze(AnalyzeRequest.builder().table(table).build());

    ArgumentCaptor<TableOperationsRow> captor = ArgumentCaptor.forClass(TableOperationsRow.class);
    verify(operationsRepo).save(captor.capture());
    assertThat(captor.getValue().getAttempts()).isEqualTo(4);
    assertThat(captor.getValue().getOutcome()).isNull();
    assertThat(captor.getValue().getCompletedAt()).isNull();
  }

  @Test
  void analyze_timedOutCurrentOpWithoutNextEligibleAt_recordsBackoff_andDefers() {
    TableStatsRow statsEntity =
        TableStatsRow.builder().tableUuid("uuid-1").databaseName(DB).tableName("tbl1").build();
    TableDto expectedTable = TableDto.fromRow(statsEntity);
    // A submitted op that crossed the stale timeout with no reported outcome (dead/missed job) and
    // no next_eligible_at yet — the completion callback never ran to write its retry time.
    TableOperationsRow staleOp = submittedOpRow("op-dead", Instant.now().minusSeconds(20_000));
    Instant backoffUntil = Instant.now().plusSeconds(3_600);

    when(statsRepo.find(eq(Optional.of(DB)), eq(Optional.empty()), eq(Optional.empty()), any()))
        .thenReturn(List.of(statsEntity));
    when(operationsRepo.find(
            eq(Optional.of(OFD_DB)),
            eq(Optional.empty()),
            eq(Optional.empty()),
            eq(Optional.of(DB)),
            eq(Optional.empty()),
            eq(Optional.empty()),
            eq(Optional.empty()),
            any()))
        .thenReturn(List.of(staleOp));
    when(analyzer.isEnabled(expectedTable)).thenReturn(true);
    when(analyzer.isActiveOpTimedOut(any())).thenReturn(true);
    when(analyzer.nextEligibleAt(any(Instant.class), eq(false), anyInt())).thenReturn(backoffUntil);
    when(operationsRepo.recordExpiry(
            "op-dead", staleOp.getScheduledAt(), "job-op-dead", backoffUntil))
        .thenReturn(1, 0);

    runner.analyze(AnalyzeRequest.builder().operationTypes(java.util.Set.of(OFD_TYPE)).build());

    // A second pass with the same stale snapshot loses the update and must not emit or retry.
    runner.analyze(AnalyzeRequest.builder().operationTypes(java.util.Set.of(OFD_TYPE)).build());
    verify(operationsRepo, never()).save(any());
    verify(analyzer, never()).shouldSchedule(any(), any());
    ArgumentCaptor<OperationEventDto> eventCaptor =
        ArgumentCaptor.forClass(OperationEventDto.class);
    verify(eventPublisher).publishEvent(eventCaptor.capture());
    OperationEventDto event = eventCaptor.getValue();
    assertThat(event.getOperationId()).isEqualTo("op-dead");
    assertThat(event.getTableUuid()).isEqualTo("uuid-1");
    assertThat(event.getEventType()).isEqualTo(OperationEventDto.EventType.TIMED_OUT);
    assertThat(event.getJobId()).isEqualTo("job-op-dead");
    assertThat(event.getFailureReason()).contains("timed out");
  }

  @Test
  void launchExpiryBacksOffWithoutReportingASecondFailure() {
    TableStatsRow stats =
        TableStatsRow.builder().tableUuid("uuid-1").databaseName(DB).tableName("tbl1").build();
    Instant scheduled = Instant.now().minusSeconds(360);
    Instant retry = Instant.now().plusSeconds(3600);
    TableOperationsRow op =
        submittedOpRow("unconfirmed", scheduled).toBuilder().jobId(null).attempts(2).build();
    when(statsRepo.find(eq(Optional.of(DB)), eq(Optional.empty()), eq(Optional.empty()), any()))
        .thenReturn(List.of(stats));
    stubOpsFind(List.of(op));
    when(analyzer.isEnabled(TableDto.fromRow(stats))).thenReturn(true);
    when(analyzer.isActiveOpTimedOut(any())).thenReturn(true);
    when(analyzer.nextEligibleAt(any(), eq(false), eq(2))).thenReturn(retry);
    when(operationsRepo.recordExpiry(op.getId(), scheduled, null, retry)).thenReturn(1);

    runner.analyze(AnalyzeRequest.builder().databaseName(DB).build());

    verify(operationsRepo).recordExpiry(op.getId(), scheduled, null, retry);
    verify(operationsRepo, never()).save(any());
    verify(eventPublisher, never()).publishEvent(any(OperationEventDto.class));
  }

  @Test
  void analyze_timedOutCurrentOpAlreadyHasNextEligibleAt_doesNotRewrite() {
    TableStatsRow statsEntity =
        TableStatsRow.builder().tableUuid("uuid-1").databaseName(DB).tableName("tbl1").build();
    TableDto expectedTable = TableDto.fromRow(statsEntity);
    // Same dead job, but next_eligible_at is already set (written on an earlier pass). The gate —
    // not a
    // rewrite — now governs it, so the expiry-write must be a no-op.
    TableOperationsRow staleBackedOffOp =
        submittedOpRow("op-dead", Instant.now().minusSeconds(20_000))
            .toBuilder()
            .nextEligibleAt(Instant.now().plusSeconds(3_600))
            .build();

    when(statsRepo.find(eq(Optional.of(DB)), eq(Optional.empty()), eq(Optional.empty()), any()))
        .thenReturn(List.of(statsEntity));
    when(operationsRepo.find(
            eq(Optional.of(OFD_DB)),
            eq(Optional.empty()),
            eq(Optional.empty()),
            eq(Optional.of(DB)),
            eq(Optional.empty()),
            eq(Optional.empty()),
            eq(Optional.empty()),
            any()))
        .thenReturn(List.of(staleBackedOffOp));
    when(analyzer.isEnabled(expectedTable)).thenReturn(true);

    runner.analyze(AnalyzeRequest.builder().operationTypes(java.util.Set.of(OFD_TYPE)).build());

    verify(operationsRepo, never()).recordExpiry(any(), any(), any(), any());
    verify(operationsRepo, never()).save(any());
    verify(eventPublisher, never()).publishEvent(any(OperationEventDto.class));
    verify(analyzer)
        .shouldSchedule(expectedTable, Optional.of(TableOperationDto.fromRow(staleBackedOffOp)));
  }

  private static TableOperationsRow submittedOpRow(String id, Instant scheduledAt) {
    return TableOperationsRow.builder()
        .id(id)
        .status(com.linkedin.openhouse.optimizer.db.OperationStatus.SCHEDULED)
        .tableUuid("uuid-1")
        .databaseName(DB)
        .tableName("tbl1")
        .operationType(OFD_DB)
        .createdAt(scheduledAt.minusSeconds(100))
        .scheduledAt(scheduledAt)
        .jobId("job-" + id)
        .build();
  }

  @Test
  void analyze_insertsNewRow_forEligibleTableWithNoExistingOp() {
    TableStatsRow statsEntity =
        TableStatsRow.builder().tableUuid("uuid-1").databaseName(DB).tableName("tbl1").build();

    TableDto expectedTable = TableDto.fromRow(statsEntity);

    when(statsRepo.find(eq(Optional.of(DB)), eq(Optional.empty()), eq(Optional.empty()), any()))
        .thenReturn(List.of(statsEntity));
    when(operationsRepo.find(
            eq(Optional.of(OFD_DB)),
            eq(Optional.empty()),
            eq(Optional.empty()),
            eq(Optional.of(DB)),
            eq(Optional.empty()),
            eq(Optional.empty()),
            eq(Optional.empty()),
            any()))
        .thenReturn(Collections.emptyList());
    when(analyzer.isEnabled(expectedTable)).thenReturn(true);
    when(analyzer.shouldSchedule(expectedTable, Optional.empty())).thenReturn(true);

    runner.analyze(AnalyzeRequest.builder().operationTypes(java.util.Set.of(OFD_TYPE)).build());

    ArgumentCaptor<TableOperationsRow> captor = ArgumentCaptor.forClass(TableOperationsRow.class);
    verify(operationsRepo).save(captor.capture());
    TableOperationsRow saved = captor.getValue();
    assertThat(saved.getTableUuid()).isEqualTo("uuid-1");
    assertThat(saved.getDatabaseName()).isEqualTo(DB);
    assertThat(saved.getTableName()).isEqualTo("tbl1");
    assertThat(saved.getOperationType()).isEqualTo(OFD_DB);
    assertThat(saved.getStatus())
        .isEqualTo(com.linkedin.openhouse.optimizer.db.OperationStatus.PENDING);
    assertThat(saved.getId()).isNotNull();
    // First attempt since success → counter starts at 1.
    assertThat(saved.getAttempts()).isEqualTo(1);
  }

  @Test
  void analyze_attempts_carriesForwardFromPriorOp() {
    TableStatsRow statsEntity =
        TableStatsRow.builder().tableUuid("uuid-1").databaseName(DB).tableName("tbl1").build();
    TableDto expectedTable = TableDto.fromRow(statsEntity);
    TableOperationsRow priorOp =
        TableOperationsRow.builder()
            .id("prior-op")
            .status(com.linkedin.openhouse.optimizer.db.OperationStatus.SCHEDULED)
            .tableUuid("uuid-1")
            .databaseName(DB)
            .tableName("tbl1")
            .operationType(OFD_DB)
            .createdAt(Instant.now().minusSeconds(10_000))
            .scheduledAt(Instant.now().minusSeconds(9_000))
            .attempts(2)
            .build();

    when(statsRepo.find(eq(Optional.of(DB)), eq(Optional.empty()), eq(Optional.empty()), any()))
        .thenReturn(List.of(statsEntity));
    stubOpsFind(List.of(priorOp));
    when(analyzer.isEnabled(expectedTable)).thenReturn(true);
    when(analyzer.shouldSchedule(eq(expectedTable), any())).thenReturn(true);

    runner.analyze(AnalyzeRequest.builder().operationTypes(java.util.Set.of(OFD_TYPE)).build());

    ArgumentCaptor<TableOperationsRow> captor = ArgumentCaptor.forClass(TableOperationsRow.class);
    verify(operationsRepo).save(captor.capture());
    // Prior attempt was 2 and the latest run did not succeed → next attempt is 3.
    assertThat(captor.getValue().getAttempts()).isEqualTo(3);
  }

  @Test
  void analyze_attempts_resetsAfterSuccess() {
    TableStatsRow statsEntity =
        TableStatsRow.builder().tableUuid("uuid-1").databaseName(DB).tableName("tbl1").build();
    TableDto expectedTable = TableDto.fromRow(statsEntity);
    TableOperationsRow priorOp =
        TableOperationsRow.builder()
            .id("prior-op")
            .status(com.linkedin.openhouse.optimizer.db.OperationStatus.SCHEDULED)
            .tableUuid("uuid-1")
            .databaseName(DB)
            .tableName("tbl1")
            .operationType(OFD_DB)
            .createdAt(Instant.now().minusSeconds(10_000))
            .scheduledAt(Instant.now().minusSeconds(9_000))
            .attempts(4)
            .outcome(HistoryStatus.SUCCESS)
            .completedAt(Instant.now().minusSeconds(8_000))
            .build();

    when(statsRepo.find(eq(Optional.of(DB)), eq(Optional.empty()), eq(Optional.empty()), any()))
        .thenReturn(List.of(statsEntity));
    stubOpsFind(List.of(priorOp));
    when(analyzer.isEnabled(expectedTable)).thenReturn(true);
    when(analyzer.shouldSchedule(eq(expectedTable), any())).thenReturn(true);

    runner.analyze(AnalyzeRequest.builder().operationTypes(java.util.Set.of(OFD_TYPE)).build());

    ArgumentCaptor<TableOperationsRow> captor = ArgumentCaptor.forClass(TableOperationsRow.class);
    verify(operationsRepo).save(captor.capture());
    // Latest run succeeded → next attempt resets to 1.
    assertThat(captor.getValue().getAttempts()).isEqualTo(1);
  }

  @Test
  void analyze_attempts_carriesForwardWhenOnlyAnOlderOperationSucceeded() {
    TableStatsRow statsEntity =
        TableStatsRow.builder().tableUuid("uuid-1").databaseName(DB).tableName("tbl1").build();
    TableDto expectedTable = TableDto.fromRow(statsEntity);
    // The prior op timed out without reporting a result; its expiry backoff has elapsed.
    TableOperationsRow priorOp =
        TableOperationsRow.builder()
            .id("prior-op")
            .status(com.linkedin.openhouse.optimizer.db.OperationStatus.SCHEDULED)
            .tableUuid("uuid-1")
            .databaseName(DB)
            .tableName("tbl1")
            .operationType(OFD_DB)
            .createdAt(Instant.now().minusSeconds(10_000))
            .scheduledAt(Instant.now().minusSeconds(9_000))
            .nextEligibleAt(Instant.now().minusSeconds(60))
            .attempts(2)
            .build();

    when(statsRepo.find(eq(Optional.of(DB)), eq(Optional.empty()), eq(Optional.empty()), any()))
        .thenReturn(List.of(statsEntity));
    TableOperationsRow older =
        submittedOpRow("older-op", Instant.now().minusSeconds(20_000))
            .toBuilder()
            .outcome(HistoryStatus.SUCCESS)
            .completedAt(Instant.now())
            .build();
    stubOpsFind(List.of(priorOp, older));
    when(analyzer.isEnabled(expectedTable)).thenReturn(true);
    when(analyzer.shouldSchedule(eq(expectedTable), any())).thenReturn(true);

    runner.analyze(AnalyzeRequest.builder().operationTypes(java.util.Set.of(OFD_TYPE)).build());

    ArgumentCaptor<TableOperationsRow> captor = ArgumentCaptor.forClass(TableOperationsRow.class);
    verify(operationsRepo).save(captor.capture());
    // Only the prior op's own success resets the count; it timed out, so the next attempt is 3.
    assertThat(captor.getValue().getAttempts()).isEqualTo(3);
  }

  @Test
  void analyze_noOp_whenCadencePolicyReturnsFalseForPending() {
    TableStatsRow statsEntity =
        TableStatsRow.builder().tableUuid("uuid-1").databaseName(DB).tableName("tbl1").build();

    TableDto expectedTable = TableDto.fromRow(statsEntity);

    TableOperationsRow existingEntity =
        TableOperationsRow.builder()
            .id("existing-op-id")
            .status(com.linkedin.openhouse.optimizer.db.OperationStatus.PENDING)
            .tableUuid("uuid-1")
            .operationType(OFD_DB)
            .createdAt(Instant.now())
            .build();

    when(statsRepo.find(eq(Optional.of(DB)), eq(Optional.empty()), eq(Optional.empty()), any()))
        .thenReturn(List.of(statsEntity));
    when(operationsRepo.find(
            eq(Optional.of(OFD_DB)),
            eq(Optional.empty()),
            eq(Optional.empty()),
            eq(Optional.of(DB)),
            eq(Optional.empty()),
            eq(Optional.empty()),
            eq(Optional.empty()),
            any()))
        .thenReturn(List.of(existingEntity));
    when(analyzer.isEnabled(expectedTable)).thenReturn(true);

    TableOperationDto existingOp = TableOperationDto.fromRow(existingEntity);
    when(analyzer.shouldSchedule(expectedTable, Optional.of(existingOp))).thenReturn(false);

    runner.analyze(AnalyzeRequest.builder().operationTypes(java.util.Set.of(OFD_TYPE)).build());

    verify(operationsRepo, never()).save(any());
  }

  @Test
  void analyze_skipsTable_whenNotEnabled() {
    TableStatsRow statsEntity =
        TableStatsRow.builder().tableUuid("uuid-1").databaseName(DB).build();

    TableDto expectedTable = TableDto.fromRow(statsEntity);

    when(statsRepo.find(eq(Optional.of(DB)), eq(Optional.empty()), eq(Optional.empty()), any()))
        .thenReturn(List.of(statsEntity));
    when(operationsRepo.find(
            eq(Optional.of(OFD_DB)),
            eq(Optional.empty()),
            eq(Optional.empty()),
            eq(Optional.of(DB)),
            eq(Optional.empty()),
            eq(Optional.empty()),
            eq(Optional.empty()),
            any()))
        .thenReturn(Collections.emptyList());
    when(analyzer.isEnabled(expectedTable)).thenReturn(false);

    runner.analyze(AnalyzeRequest.builder().operationTypes(java.util.Set.of(OFD_TYPE)).build());

    verify(operationsRepo, never()).save(any());
  }

  @Test
  void analyze_skipsTable_whenShouldScheduleReturnsFalse() {
    TableStatsRow statsEntity =
        TableStatsRow.builder().tableUuid("uuid-1").databaseName(DB).build();

    TableDto expectedTable = TableDto.fromRow(statsEntity);

    TableOperationsRow scheduled =
        TableOperationsRow.builder()
            .id("op-id")
            .status(com.linkedin.openhouse.optimizer.db.OperationStatus.SCHEDULED)
            .tableUuid("uuid-1")
            .operationType(OFD_DB)
            .createdAt(Instant.now())
            .build();

    when(statsRepo.find(eq(Optional.of(DB)), eq(Optional.empty()), eq(Optional.empty()), any()))
        .thenReturn(List.of(statsEntity));
    when(operationsRepo.find(
            eq(Optional.of(OFD_DB)),
            eq(Optional.empty()),
            eq(Optional.empty()),
            eq(Optional.of(DB)),
            eq(Optional.empty()),
            eq(Optional.empty()),
            eq(Optional.empty()),
            any()))
        .thenReturn(List.of(scheduled));
    when(analyzer.isEnabled(expectedTable)).thenReturn(true);

    TableOperationDto scheduledOp = TableOperationDto.fromRow(scheduled);
    when(analyzer.shouldSchedule(expectedTable, Optional.of(scheduledOp))).thenReturn(false);

    runner.analyze(AnalyzeRequest.builder().operationTypes(java.util.Set.of(OFD_TYPE)).build());

    verify(operationsRepo, never()).save(any());
  }

  @Test
  void analyze_skipsTable_whenTableUuidIsNull() {
    TableStatsRow statsEntity = TableStatsRow.builder().databaseName(DB).build();

    when(statsRepo.find(eq(Optional.of(DB)), eq(Optional.empty()), eq(Optional.empty()), any()))
        .thenReturn(List.of(statsEntity));
    when(operationsRepo.find(
            eq(Optional.of(OFD_DB)),
            eq(Optional.empty()),
            eq(Optional.empty()),
            eq(Optional.of(DB)),
            eq(Optional.empty()),
            eq(Optional.empty()),
            eq(Optional.empty()),
            any()))
        .thenReturn(Collections.emptyList());

    runner.analyze(AnalyzeRequest.builder().operationTypes(java.util.Set.of(OFD_TYPE)).build());

    verify(operationsRepo, never()).save(any());
  }

  @Test
  void analyzeRequest_withNonMatchingOperationType_isNoOp() {
    // The only registered analyzer is OFD; filtering to STATS selects nothing.
    runner.analyze(
        AnalyzeRequest.builder()
            .operationTypes(java.util.Set.of(OperationTypeDto.TABLE_STATS_COLLECTION))
            .build());

    verify(statsRepo, never()).findDistinctDatabaseNames();
    verify(statsRepo, never()).find(any(), any(), any(), any());
    verify(operationsRepo, never()).save(any());
  }

  @Test
  void analyzeRequest_withTable_dispatchesToCommitPath_withoutReadingTableStats() {
    TableDto table =
        TableDto.builder().tableUuid("uuid-1").databaseName(DB).tableId("tbl1").build();
    when(operationsRepo.find(
            eq(Optional.empty()),
            eq(Optional.empty()),
            eq(Optional.of("uuid-1")),
            eq(Optional.of(DB)),
            eq(Optional.of("tbl1")),
            eq(Optional.empty()),
            eq(Optional.empty()),
            any()))
        .thenReturn(Collections.emptyList());
    when(analyzer.triggersOnCommit(table)).thenReturn(true);
    when(analyzer.isEnabled(table)).thenReturn(true);
    when(analyzer.shouldSchedule(table, Optional.empty())).thenReturn(true);

    runner.analyze(AnalyzeRequest.builder().table(table).build());

    verify(operationsRepo).save(any());
    // Commit path uses the in-memory stats; it never scans table_stats or resolves databases.
    verify(statsRepo, never()).find(any(), any(), any(), any());
    verify(statsRepo, never()).findDistinctDatabaseNames();
  }

  @Test
  void analyzeRequest_withDatabaseFilter_scansOnlyThatDatabase_withoutResolvingAllDatabases() {
    TableStatsRow statsEntity =
        TableStatsRow.builder().tableUuid("uuid-1").databaseName(DB).tableName("tbl1").build();
    TableDto expectedTable = TableDto.fromRow(statsEntity);

    when(statsRepo.find(eq(Optional.of(DB)), eq(Optional.empty()), eq(Optional.empty()), any()))
        .thenReturn(List.of(statsEntity));
    when(operationsRepo.find(
            eq(Optional.of(OFD_DB)),
            eq(Optional.empty()),
            eq(Optional.empty()),
            eq(Optional.of(DB)),
            eq(Optional.empty()),
            eq(Optional.empty()),
            eq(Optional.empty()),
            any()))
        .thenReturn(Collections.emptyList());
    when(analyzer.isEnabled(expectedTable)).thenReturn(true);
    when(analyzer.shouldSchedule(expectedTable, Optional.empty())).thenReturn(true);

    runner.analyze(AnalyzeRequest.builder().databaseName(DB).build());

    verify(operationsRepo).save(any());
    // A supplied database filter short-circuits the all-databases resolution.
    verify(statsRepo, never()).findDistinctDatabaseNames();
  }

  private void stubOpsFind(List<TableOperationsRow> rows) {
    when(operationsRepo.find(
            eq(Optional.of(OFD_DB)),
            eq(Optional.empty()),
            eq(Optional.empty()),
            eq(Optional.of(DB)),
            eq(Optional.empty()),
            eq(Optional.empty()),
            eq(Optional.empty()),
            any()))
        .thenReturn(rows);
  }
}
