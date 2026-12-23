package com.linkedin.openhouse.optimizer.analyzer;

import static org.assertj.core.api.Assertions.assertThat;

import com.linkedin.openhouse.optimizer.model.HistoryStatusDto;
import com.linkedin.openhouse.optimizer.model.OperationStatusDto;
import com.linkedin.openhouse.optimizer.model.TableDto;
import com.linkedin.openhouse.optimizer.model.TableOperationDto;
import com.linkedin.openhouse.optimizer.model.TableOperationsHistoryDto;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class CadenceBasedOrphanFilesDeletionAnalyzerTest {

  private static final Duration TEST_SUCCESS_INTERVAL = Duration.ofHours(24);
  private static final Duration TEST_FAILURE_INTERVAL = Duration.ofHours(1);
  private static final Duration TEST_STALE_TIMEOUT = Duration.ofHours(2);

  private CadenceBasedOrphanFilesDeletionAnalyzer analyzer;

  @BeforeEach
  void setUp() {
    analyzer =
        new CadenceBasedOrphanFilesDeletionAnalyzer(
            new CadencePolicy(TEST_SUCCESS_INTERVAL, TEST_FAILURE_INTERVAL, TEST_STALE_TIMEOUT));
  }

  // --- decide: the OFD opt-in ---

  @Test
  void decide_isRun_neverRun_whenOptedInWithNoHistory() {
    AnalyzerDecision decision = analyzer.decide(tableWithProperty(true), Optional.empty());

    assertThat(decision.getVerdict()).isEqualTo(AnalyzerVerdict.RUN);
    assertThat(decision.getReason().getCode()).isEqualTo("NEVER_RUN");
  }

  @Test
  void decide_isDisabled_withOptInPropertyOnly_whenPropertyUnset() {
    AnalyzerDecision decision =
        analyzer.decide(TableDto.builder().tableUuid("uuid").build(), Optional.empty());

    assertThat(decision.getVerdict()).isEqualTo(AnalyzerVerdict.DISABLED);
    assertThat(decision.getReason().getCode()).isEqualTo("NOT_OPTED_IN");
    assertThat(decision.getReason().getDetails())
        .isEqualTo(Map.of("optInProperty", "maintenance.optimizer.ofd.enabled"));
  }

  @Test
  void decide_isDisabled_withOptInValue_whenPropertyFalse() {
    AnalyzerDecision decision = analyzer.decide(tableWithProperty(false), Optional.empty());

    assertThat(decision.getVerdict()).isEqualTo(AnalyzerVerdict.DISABLED);
    assertThat(decision.getReason().getCode()).isEqualTo("NOT_OPTED_IN");
    assertThat(decision.getReason().getDetails())
        .isEqualTo(
            Map.of("optInProperty", "maintenance.optimizer.ofd.enabled", "optInValue", "false"));
  }

  // --- replica policy ---

  @Test
  void runsOnReplica_isTrue_soOfdRunsOnReplicaTablesLikeLegacy() {
    // OFD must run on replicas (it only deletes unreferenced storage files, and the primary's OFD
    // cleans only the primary's storage). This mirrors the legacy jobs scheduler, where OFD is not
    // gated by isPrimary(). Guards against a regression back to the default (skip on replica).
    assertThat(analyzer.runsOnReplica()).isTrue();
  }

  // --- shouldSchedule: no existing op ---

  @Test
  void shouldSchedule_noOp_noHistory_returnsTrue() {
    assertThat(
            analyzer.shouldSchedule(tableWithProperty(true), Optional.empty(), Optional.empty(), 0))
        .isTrue();
  }

  @Test
  void shouldSchedule_noOp_successHistoryAfterCooldown_returnsTrue() {
    Instant longAgo = Instant.now().minus(TEST_SUCCESS_INTERVAL).minusSeconds(60);
    assertThat(
            analyzer.shouldSchedule(
                tableWithProperty(true),
                Optional.empty(),
                Optional.of(historyWithStatus(HistoryStatusDto.SUCCESS, longAgo)),
                0))
        .isTrue();
  }

  @Test
  void shouldSchedule_noOp_successHistoryBeforeCooldown_returnsFalse() {
    Instant recent = Instant.now().minus(TEST_SUCCESS_INTERVAL).plusSeconds(60);
    assertThat(
            analyzer.shouldSchedule(
                tableWithProperty(true),
                Optional.empty(),
                Optional.of(historyWithStatus(HistoryStatusDto.SUCCESS, recent)),
                0))
        .isFalse();
  }

  @Test
  void shouldSchedule_noOp_failedHistoryAfterRetry_returnsTrue() {
    Instant longAgo = Instant.now().minus(TEST_FAILURE_INTERVAL).minusSeconds(60);
    assertThat(
            analyzer.shouldSchedule(
                tableWithProperty(true),
                Optional.empty(),
                Optional.of(historyWithStatus(HistoryStatusDto.FAILED, longAgo)),
                1))
        .isTrue();
  }

  @Test
  void shouldSchedule_noOp_failedHistoryBeforeRetry_returnsFalse() {
    Instant recent = Instant.now().minus(TEST_FAILURE_INTERVAL).plusSeconds(60);
    assertThat(
            analyzer.shouldSchedule(
                tableWithProperty(true),
                Optional.empty(),
                Optional.of(historyWithStatus(HistoryStatusDto.FAILED, recent)),
                1))
        .isFalse();
  }

  // --- shouldSchedule: active op (non-CANCELED) → analyzer stays out ---

  @Test
  void shouldSchedule_pending_returnsFalse() {
    assertThat(
            analyzer.shouldSchedule(
                tableWithProperty(true),
                Optional.of(opWithStatus(OperationStatusDto.PENDING)),
                Optional.empty(),
                0))
        .isFalse();
  }

  @Test
  void shouldSchedule_scheduling_returnsFalse() {
    assertThat(
            analyzer.shouldSchedule(
                tableWithProperty(true),
                Optional.of(opWithStatus(OperationStatusDto.SCHEDULING)),
                Optional.empty(),
                0))
        .isFalse();
  }

  @Test
  void shouldSchedule_scheduled_returnsFalse_regardlessOfHistory() {
    Instant historyAt = Instant.now().minus(TEST_SUCCESS_INTERVAL).minusSeconds(60);
    assertThat(
            analyzer.shouldSchedule(
                tableWithProperty(true),
                Optional.of(opWithStatus(OperationStatusDto.SCHEDULED)),
                Optional.of(historyWithStatus(HistoryStatusDto.SUCCESS, historyAt)),
                0))
        .isFalse();
  }

  // --- shouldSchedule: CANCELED → cadence on history ---

  @Test
  void shouldSchedule_canceled_successHistoryAfterCooldown_returnsTrue() {
    Instant longAgo = Instant.now().minus(TEST_SUCCESS_INTERVAL).minusSeconds(60);
    assertThat(
            analyzer.shouldSchedule(
                tableWithProperty(true),
                Optional.of(opWithStatus(OperationStatusDto.CANCELED)),
                Optional.of(historyWithStatus(HistoryStatusDto.SUCCESS, longAgo)),
                0))
        .isTrue();
  }

  @Test
  void shouldSchedule_canceled_successHistoryBeforeCooldown_returnsFalse() {
    Instant recent = Instant.now().minus(TEST_SUCCESS_INTERVAL).plusSeconds(60);
    assertThat(
            analyzer.shouldSchedule(
                tableWithProperty(true),
                Optional.of(opWithStatus(OperationStatusDto.CANCELED)),
                Optional.of(historyWithStatus(HistoryStatusDto.SUCCESS, recent)),
                0))
        .isFalse();
  }

  @Test
  void shouldSchedule_canceled_noHistory_returnsTrue() {
    assertThat(
            analyzer.shouldSchedule(
                tableWithProperty(true),
                Optional.of(opWithStatus(OperationStatusDto.CANCELED)),
                Optional.empty(),
                0))
        .isTrue();
  }

  // --- shouldSchedule: SCHEDULING/SCHEDULED past the stale timeout → dead job, reschedule ---

  @Test
  void shouldSchedule_scheduledPastStaleTimeout_noHistory_returnsTrue() {
    // Job submitted long ago but never reached a terminal state (missed/hung callback): the
    // SCHEDULED row is treated as dead so the table is rescheduled rather than wedged forever.
    Instant staleAt = Instant.now().minus(TEST_STALE_TIMEOUT).minusSeconds(60);
    assertThat(
            analyzer.shouldSchedule(
                tableWithProperty(true),
                Optional.of(opScheduledAt(OperationStatusDto.SCHEDULED, staleAt)),
                Optional.empty(),
                0))
        .isTrue();
  }

  @Test
  void shouldSchedule_scheduledWithinStaleTimeout_returnsFalse() {
    // A recently-submitted job is still live; the analyzer stays out.
    Instant recent = Instant.now().minus(TEST_STALE_TIMEOUT).plusSeconds(60);
    assertThat(
            analyzer.shouldSchedule(
                tableWithProperty(true),
                Optional.of(opScheduledAt(OperationStatusDto.SCHEDULED, recent)),
                Optional.empty(),
                0))
        .isFalse();
  }

  @Test
  void shouldSchedule_schedulingPastStaleTimeout_returnsTrue() {
    // A scheduler that claimed the row but died before recording a jobId also wedges without this.
    Instant staleAt = Instant.now().minus(TEST_STALE_TIMEOUT).minusSeconds(60);
    assertThat(
            analyzer.shouldSchedule(
                tableWithProperty(true),
                Optional.of(opScheduledAt(OperationStatusDto.SCHEDULING, staleAt)),
                Optional.empty(),
                0))
        .isTrue();
  }

  @Test
  void shouldSchedule_staleScheduled_stillHonorsHistoryCadence_returnsFalse() {
    // Even when the SCHEDULED row is dead, a recent successful run means the data is fresh, so the
    // cadence guard still suppresses a redundant reschedule.
    Instant staleAt = Instant.now().minus(TEST_STALE_TIMEOUT).minusSeconds(60);
    Instant recentSuccess = Instant.now().minus(TEST_SUCCESS_INTERVAL).plusSeconds(60);
    assertThat(
            analyzer.shouldSchedule(
                tableWithProperty(true),
                Optional.of(opScheduledAt(OperationStatusDto.SCHEDULED, staleAt)),
                Optional.of(historyWithStatus(HistoryStatusDto.SUCCESS, recentSuccess)),
                0))
        .isFalse();
  }

  // --- helpers ---

  private TableDto tableWithProperty(boolean enabled) {
    return TableDto.builder()
        .tableUuid("test-uuid")
        .databaseName("db1")
        .tableId("tbl1")
        .tableProperties(
            Map.of(
                CadenceBasedOrphanFilesDeletionAnalyzer.OFD_ENABLED_PROPERTY,
                Boolean.toString(enabled)))
        .build();
  }

  private TableOperationDto opWithStatus(OperationStatusDto status) {
    return TableOperationDto.builder().status(status).build();
  }

  private TableOperationDto opScheduledAt(OperationStatusDto status, Instant scheduledAt) {
    return TableOperationDto.builder().status(status).scheduledAt(scheduledAt).build();
  }

  private TableOperationsHistoryDto historyWithStatus(
      HistoryStatusDto status, Instant completedAt) {
    return TableOperationsHistoryDto.builder()
        .id("hist-id")
        .tableUuid("test-uuid")
        .operationType(
            com.linkedin.openhouse.optimizer.model.OperationTypeDto.ORPHAN_FILES_DELETION)
        .completedAt(completedAt)
        .status(status)
        .build();
  }
}
