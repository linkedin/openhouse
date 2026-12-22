package com.linkedin.openhouse.optimizer.analyzer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.linkedin.openhouse.optimizer.db.TableOperationsHistoryRow;
import com.linkedin.openhouse.optimizer.db.TableOperationsRow;
import com.linkedin.openhouse.optimizer.db.TableStatsRow;
import com.linkedin.openhouse.optimizer.model.OperationTypeDto;
import com.linkedin.openhouse.optimizer.model.TableDto;
import com.linkedin.openhouse.optimizer.model.TableOperationDto;
import com.linkedin.openhouse.optimizer.model.TableOperationsHistoryDto;
import com.linkedin.openhouse.optimizer.repository.TableOperationsHistoryRepository;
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

@ExtendWith(MockitoExtension.class)
class AnalyzerRunnerTest {

  private static final OperationTypeDto OFD_TYPE = OperationTypeDto.ORPHAN_FILES_DELETION;
  private static final com.linkedin.openhouse.optimizer.db.OperationType OFD_DB =
      com.linkedin.openhouse.optimizer.db.OperationType.ORPHAN_FILES_DELETION;
  private static final String DB = "db1";

  @Mock private TableStatsRepository statsRepo;
  @Mock private TableOperationsRepository operationsRepo;
  @Mock private TableOperationsHistoryRepository historyRepo;
  @Mock private OperationAnalyzer analyzer;
  @Mock private AnalyzerDecisionAuditor auditor;

  private AnalyzerRunner runner;

  @BeforeEach
  void setUp() {
    runner = new AnalyzerRunner(List.of(analyzer), statsRepo, operationsRepo, historyRepo, auditor);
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
    when(historyRepo.find(eq("uuid-1"), any())).thenReturn(Collections.emptyList());
    when(analyzer.triggersOnCommit(table)).thenReturn(true);
    when(analyzer.decide(table, Optional.empty()))
        .thenReturn(
            AnalyzerDecision.builder()
                .verdict(AnalyzerVerdict.YES)
                .reason(CadencePolicy.NEVER_RUN)
                .build());
    when(analyzer.shouldSchedule(table, Optional.empty(), Optional.empty(), 0)).thenReturn(true);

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
  void analyzeTable_skipsMaintenanceAnalyzer_forReplicaTable() throws Exception {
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
    when(historyRepo.find(eq("uuid-1"), any())).thenReturn(Collections.emptyList());
    when(analyzer.triggersOnCommit(replica)).thenReturn(true);

    runner.analyze(AnalyzeRequest.builder().table(replica).build());

    // Audited as DISABLED before the analyzer is consulted; the pass ends at the audit.
    ArgumentCaptor<AnalyzerDecisionEvent> captor =
        ArgumentCaptor.forClass(AnalyzerDecisionEvent.class);
    verify(auditor).record(captor.capture());
    assertThat(captor.getValue().getDecision().getVerdict()).isEqualTo(AnalyzerVerdict.DISABLED);
    assertThat(captor.getValue().getDecision().getReason()).isEqualTo("REPLICA_TABLE");
    assertThat(captor.getValue().getDecision().getDetails())
        .isEqualTo(java.util.Map.of("tableType", "REPLICA_TABLE"));
    verify(analyzer, never()).decide(any(), any());
    verify(analyzer, never()).shouldSchedule(any(), any(), any(), anyInt());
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
    when(historyRepo.find(eq("uuid-1"), any())).thenReturn(Collections.emptyList());
    when(analyzer.triggersOnCommit(replica)).thenReturn(true);
    when(analyzer.runsOnReplica()).thenReturn(true);
    when(analyzer.decide(replica, Optional.empty()))
        .thenReturn(
            AnalyzerDecision.builder()
                .verdict(AnalyzerVerdict.YES)
                .reason(CadencePolicy.NEVER_RUN)
                .build());
    when(analyzer.shouldSchedule(replica, Optional.empty(), Optional.empty(), 0)).thenReturn(true);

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
    verify(historyRepo, never()).find(any(), any());
    verify(operationsRepo, never()).save(any());
  }

  @Test
  void analyze_countsConsecutiveFailures_fromRecentSubmissions_andPassesToShouldSchedule() {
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
    // Latest run FAILED → not healthy → the runner walks recent submissions to measure the streak.
    TableOperationsHistoryRow latestRun = failedHistoryRow("op-1", Instant.now().minusSeconds(100));
    when(historyRepo.findLatest(eq(OFD_DB), any())).thenReturn(List.of(latestRun));
    // Three submissions, each with a FAILED outcome (history shares the submission's op id).
    when(operationsRepo.findRecentSubmissions(eq("uuid-1"), eq(OFD_DB), any()))
        .thenReturn(
            List.of(
                submittedOpRow("op-1", Instant.now().minusSeconds(100)),
                submittedOpRow("op-2", Instant.now().minusSeconds(200)),
                submittedOpRow("op-3", Instant.now().minusSeconds(300))));
    when(historyRepo.findRecent(eq("uuid-1"), eq(OFD_DB), any()))
        .thenReturn(
            List.of(
                failedHistoryRow("op-1", Instant.now().minusSeconds(100)),
                failedHistoryRow("op-2", Instant.now().minusSeconds(200)),
                failedHistoryRow("op-3", Instant.now().minusSeconds(300))));
    when(analyzer.decide(expectedTable, Optional.of(TableOperationsHistoryDto.fromRow(latestRun))))
        .thenReturn(
            AnalyzerDecision.builder()
                .verdict(AnalyzerVerdict.YES)
                .reason(CadencePolicy.LAST_RUN_FAILED)
                .build());
    when(analyzer.shouldSchedule(eq(expectedTable), any(), any(), eq(3))).thenReturn(false);

    runner.analyze(AnalyzeRequest.builder().operationTypes(java.util.Set.of(OFD_TYPE)).build());

    // The runner derived consecutiveFailures=3 from the recent submissions and passed it through.
    verify(analyzer).shouldSchedule(eq(expectedTable), any(), any(), eq(3));
    verify(operationsRepo, never()).save(any());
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
    when(analyzer.decide(expectedTable, Optional.empty()))
        .thenReturn(
            AnalyzerDecision.builder()
                .verdict(AnalyzerVerdict.YES)
                .reason(CadencePolicy.NEVER_RUN)
                .build());
    when(analyzer.isActiveOpTimedOut(any())).thenReturn(true);
    when(analyzer.nextEligibleAt(any(Instant.class), eq(false), anyInt())).thenReturn(backoffUntil);

    runner.analyze(AnalyzeRequest.builder().operationTypes(java.util.Set.of(OFD_TYPE)).build());

    // The dead job's failure backoff is written (so it is not rescheduled immediately) and this
    // pass defers: no streak walk, no shouldSchedule, no new PENDING row.
    ArgumentCaptor<TableOperationsRow> captor = ArgumentCaptor.forClass(TableOperationsRow.class);
    verify(operationsRepo).save(captor.capture());
    TableOperationsRow savedOp = captor.getValue();
    assertThat(savedOp.getId()).isEqualTo("op-dead");
    assertThat(savedOp.getNextEligibleAt()).isEqualTo(backoffUntil);
    verify(analyzer, never()).shouldSchedule(any(), any(), any(), anyInt());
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
    when(historyRepo.findLatest(eq(OFD_DB), any())).thenReturn(Collections.emptyList());
    when(operationsRepo.findRecentSubmissions(eq("uuid-1"), eq(OFD_DB), any()))
        .thenReturn(List.of(staleBackedOffOp));
    when(historyRepo.findRecent(eq("uuid-1"), eq(OFD_DB), any()))
        .thenReturn(Collections.emptyList());
    when(analyzer.isActiveOpTimedOut(any())).thenReturn(true);
    when(analyzer.decide(expectedTable, Optional.empty()))
        .thenReturn(
            AnalyzerDecision.builder()
                .verdict(AnalyzerVerdict.YES)
                .reason(CadencePolicy.NEVER_RUN)
                .build());
    when(analyzer.shouldSchedule(eq(expectedTable), any(), any(), eq(1))).thenReturn(false);

    runner.analyze(AnalyzeRequest.builder().operationTypes(java.util.Set.of(OFD_TYPE)).build());

    // No rewrite (next_eligible_at already set); the pass proceeds to the normal gate decision. The
    // timed-out submission still counts as one non-success in the streak passed to shouldSchedule.
    verify(operationsRepo, never()).save(any());
    verify(analyzer).shouldSchedule(eq(expectedTable), any(), any(), eq(1));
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

  private static TableOperationsHistoryRow failedHistoryRow(String id, Instant completedAt) {
    return TableOperationsHistoryRow.builder()
        .id(id)
        .tableUuid("uuid-1")
        .databaseName(DB)
        .tableName("tbl1")
        .operationType(OFD_DB)
        .completedAt(completedAt)
        .status(com.linkedin.openhouse.optimizer.db.HistoryStatus.FAILED)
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
    when(historyRepo.findLatest(eq(OFD_DB), any())).thenReturn(Collections.emptyList());
    when(analyzer.decide(expectedTable, Optional.empty()))
        .thenReturn(
            AnalyzerDecision.builder()
                .verdict(AnalyzerVerdict.YES)
                .reason(CadencePolicy.NEVER_RUN)
                .build());
    when(analyzer.shouldSchedule(expectedTable, Optional.empty(), Optional.empty(), 0))
        .thenReturn(true);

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
    when(historyRepo.findLatest(eq(OFD_DB), any())).thenReturn(Collections.emptyList());
    when(analyzer.decide(expectedTable, Optional.empty()))
        .thenReturn(
            AnalyzerDecision.builder()
                .verdict(AnalyzerVerdict.YES)
                .reason(CadencePolicy.NEVER_RUN)
                .build());
    when(analyzer.shouldSchedule(eq(expectedTable), any(), any(), anyInt())).thenReturn(true);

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
            .build();

    when(statsRepo.find(eq(Optional.of(DB)), eq(Optional.empty()), eq(Optional.empty()), any()))
        .thenReturn(List.of(statsEntity));
    stubOpsFind(List.of(priorOp));
    // Latest run SUCCEEDED → the streak resets regardless of the prior attempt count.
    TableOperationsHistoryRow latestRun =
        TableOperationsHistoryRow.builder()
            .id("prior-op")
            .tableUuid("uuid-1")
            .databaseName(DB)
            .tableName("tbl1")
            .operationType(OFD_DB)
            .completedAt(Instant.now().minusSeconds(8_000))
            .status(com.linkedin.openhouse.optimizer.db.HistoryStatus.SUCCESS)
            .build();
    when(historyRepo.findLatest(eq(OFD_DB), any())).thenReturn(List.of(latestRun));
    when(analyzer.decide(expectedTable, Optional.of(TableOperationsHistoryDto.fromRow(latestRun))))
        .thenReturn(
            AnalyzerDecision.builder()
                .verdict(AnalyzerVerdict.YES)
                .reason(CadencePolicy.SUCCESS_INTERVAL_ELAPSED)
                .build());
    when(analyzer.shouldSchedule(eq(expectedTable), any(), any(), anyInt())).thenReturn(true);

    runner.analyze(AnalyzeRequest.builder().operationTypes(java.util.Set.of(OFD_TYPE)).build());

    ArgumentCaptor<TableOperationsRow> captor = ArgumentCaptor.forClass(TableOperationsRow.class);
    verify(operationsRepo).save(captor.capture());
    // Latest run succeeded → next attempt resets to 1.
    assertThat(captor.getValue().getAttempts()).isEqualTo(1);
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
    when(historyRepo.findLatest(eq(OFD_DB), any())).thenReturn(Collections.emptyList());
    when(analyzer.decide(expectedTable, Optional.empty()))
        .thenReturn(
            AnalyzerDecision.builder()
                .verdict(AnalyzerVerdict.YES)
                .reason(CadencePolicy.NEVER_RUN)
                .build());

    TableOperationDto existingOp = TableOperationDto.fromRow(existingEntity);
    when(analyzer.shouldSchedule(expectedTable, Optional.of(existingOp), Optional.empty(), 0))
        .thenReturn(false);

    runner.analyze(AnalyzeRequest.builder().operationTypes(java.util.Set.of(OFD_TYPE)).build());

    verify(operationsRepo, never()).save(any());
  }

  @Test
  void analyze_auditsDisabledDecision_andSkipsScheduling_whenTableNotOptedIn() throws Exception {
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
    when(historyRepo.findLatest(eq(OFD_DB), any())).thenReturn(Collections.emptyList());
    when(analyzer.decide(expectedTable, Optional.empty()))
        .thenReturn(
            AnalyzerDecision.builder()
                .verdict(AnalyzerVerdict.DISABLED)
                .reason(AnalyzerDecision.NOT_OPTED_IN)
                .detail("optInProperty", "maintenance.optimizer.ofd.enabled")
                .build());

    runner.analyze(AnalyzeRequest.builder().operationTypes(java.util.Set.of(OFD_TYPE)).build());

    ArgumentCaptor<AnalyzerDecisionEvent> captor =
        ArgumentCaptor.forClass(AnalyzerDecisionEvent.class);
    verify(auditor).record(captor.capture());
    assertThat(captor.getValue().getDecision().getVerdict()).isEqualTo(AnalyzerVerdict.DISABLED);
    assertThat(captor.getValue().getDecision().getReason()).isEqualTo("NOT_OPTED_IN");
    verify(analyzer, never()).shouldSchedule(any(), any(), any(), anyInt());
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
    when(historyRepo.findLatest(eq(OFD_DB), any())).thenReturn(Collections.emptyList());
    when(analyzer.decide(expectedTable, Optional.empty()))
        .thenReturn(
            AnalyzerDecision.builder()
                .verdict(AnalyzerVerdict.YES)
                .reason(CadencePolicy.NEVER_RUN)
                .build());

    TableOperationDto scheduledOp = TableOperationDto.fromRow(scheduled);
    when(analyzer.shouldSchedule(expectedTable, Optional.of(scheduledOp), Optional.empty(), 0))
        .thenReturn(false);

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
    when(historyRepo.findLatest(any(), any())).thenReturn(Collections.emptyList());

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
    when(historyRepo.find(eq("uuid-1"), any())).thenReturn(Collections.emptyList());
    when(analyzer.triggersOnCommit(table)).thenReturn(true);
    when(analyzer.decide(table, Optional.empty()))
        .thenReturn(
            AnalyzerDecision.builder()
                .verdict(AnalyzerVerdict.YES)
                .reason(CadencePolicy.NEVER_RUN)
                .build());
    when(analyzer.shouldSchedule(table, Optional.empty(), Optional.empty(), 0)).thenReturn(true);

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
    when(historyRepo.findLatest(eq(OFD_DB), any())).thenReturn(Collections.emptyList());
    when(analyzer.decide(expectedTable, Optional.empty()))
        .thenReturn(
            AnalyzerDecision.builder()
                .verdict(AnalyzerVerdict.YES)
                .reason(CadencePolicy.NEVER_RUN)
                .build());
    when(analyzer.shouldSchedule(expectedTable, Optional.empty(), Optional.empty(), 0))
        .thenReturn(true);

    runner.analyze(AnalyzeRequest.builder().databaseName(DB).build());

    verify(operationsRepo).save(any());
    // A supplied database filter short-circuits the all-databases resolution.
    verify(statsRepo, never()).findDistinctDatabaseNames();
  }

  @Test
  void analyzeTable_auditsYesDecision_withTableIdentity_andWritesPending() throws Exception {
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
    when(historyRepo.find(eq("uuid-1"), any())).thenReturn(Collections.emptyList());
    when(analyzer.triggersOnCommit(table)).thenReturn(true);
    when(analyzer.decide(table, Optional.empty()))
        .thenReturn(
            AnalyzerDecision.builder()
                .verdict(AnalyzerVerdict.YES)
                .reason(CadencePolicy.NEVER_RUN)
                .build());
    when(analyzer.shouldSchedule(table, Optional.empty(), Optional.empty(), 0)).thenReturn(true);

    runner.analyze(AnalyzeRequest.builder().table(table).build());

    ArgumentCaptor<AnalyzerDecisionEvent> captor =
        ArgumentCaptor.forClass(AnalyzerDecisionEvent.class);
    verify(auditor).record(captor.capture());
    AnalyzerDecisionEvent event = captor.getValue();
    assertThat(event.getOperationType()).isEqualTo(OFD_TYPE);
    assertThat(event.getTableUuid()).isEqualTo("uuid-1");
    assertThat(event.getDatabaseName()).isEqualTo(DB);
    assertThat(event.getTableName()).isEqualTo("tbl1");
    assertThat(event.getDecidedAt()).isNotNull();
    assertThat(event.getDecision().getVerdict()).isEqualTo(AnalyzerVerdict.YES);
    assertThat(event.getDecision().getReason()).isEqualTo("NEVER_RUN");
    verify(operationsRepo).save(any(TableOperationsRow.class));
  }

  @Test
  void analyze_auditsNoDecision_andSkipsScheduling_whenAnalyzerSaysNo() throws Exception {
    TableStatsRow statsEntity =
        TableStatsRow.builder().tableUuid("uuid-1").databaseName(DB).tableName("tbl1").build();
    TableDto expectedTable = TableDto.fromRow(statsEntity);

    when(statsRepo.find(eq(Optional.of(DB)), eq(Optional.empty()), eq(Optional.empty()), any()))
        .thenReturn(List.of(statsEntity));
    stubOpsFind(Collections.emptyList());
    TableOperationsHistoryRow latestRun =
        TableOperationsHistoryRow.builder()
            .id("op-1")
            .tableUuid("uuid-1")
            .databaseName(DB)
            .tableName("tbl1")
            .operationType(OFD_DB)
            .completedAt(Instant.parse("2026-12-22T10:00:00Z"))
            .status(com.linkedin.openhouse.optimizer.db.HistoryStatus.SUCCESS)
            .build();
    when(historyRepo.findLatest(eq(OFD_DB), any())).thenReturn(List.of(latestRun));
    when(analyzer.decide(expectedTable, Optional.of(TableOperationsHistoryDto.fromRow(latestRun))))
        .thenReturn(
            AnalyzerDecision.builder()
                .verdict(AnalyzerVerdict.NO)
                .reason(CadencePolicy.WITHIN_SUCCESS_INTERVAL)
                .detail("lastRunCompletedAt", "2026-12-22T10:00:00Z")
                .build());

    runner.analyze(AnalyzeRequest.builder().operationTypes(java.util.Set.of(OFD_TYPE)).build());

    ArgumentCaptor<AnalyzerDecisionEvent> captor =
        ArgumentCaptor.forClass(AnalyzerDecisionEvent.class);
    verify(auditor).record(captor.capture());
    assertThat(captor.getValue().getDecision().getVerdict()).isEqualTo(AnalyzerVerdict.NO);
    assertThat(captor.getValue().getDecision().getReason()).isEqualTo("WITHIN_SUCCESS_INTERVAL");
    assertThat(captor.getValue().getDecision().getDetails())
        .isEqualTo(java.util.Map.of("lastRunCompletedAt", "2026-12-22T10:00:00Z"));
    verify(analyzer, never()).shouldSchedule(any(), any(), any(), anyInt());
    verify(operationsRepo, never()).save(any());
  }

  @Test
  void analyze_writesPending_whenAuditorFails() throws Exception {
    TableStatsRow statsEntity =
        TableStatsRow.builder().tableUuid("uuid-1").databaseName(DB).tableName("tbl1").build();
    TableDto expectedTable = TableDto.fromRow(statsEntity);

    when(statsRepo.find(eq(Optional.of(DB)), eq(Optional.empty()), eq(Optional.empty()), any()))
        .thenReturn(List.of(statsEntity));
    stubOpsFind(Collections.emptyList());
    when(historyRepo.findLatest(eq(OFD_DB), any())).thenReturn(Collections.emptyList());
    when(analyzer.decide(expectedTable, Optional.empty()))
        .thenReturn(
            AnalyzerDecision.builder()
                .verdict(AnalyzerVerdict.YES)
                .reason(CadencePolicy.NEVER_RUN)
                .build());
    when(analyzer.shouldSchedule(expectedTable, Optional.empty(), Optional.empty(), 0))
        .thenReturn(true);
    org.mockito.Mockito.doThrow(
            new AnalyzerAuditException("audit sink unavailable", new RuntimeException()))
        .when(auditor)
        .record(any());

    runner.analyze(AnalyzeRequest.builder().operationTypes(java.util.Set.of(OFD_TYPE)).build());

    verify(operationsRepo).save(any(TableOperationsRow.class));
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
