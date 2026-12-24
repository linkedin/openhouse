package com.linkedin.openhouse.optimizer.analyzer;

import static org.assertj.core.api.Assertions.assertThat;

import com.linkedin.openhouse.optimizer.model.HistoryStatusDto;
import com.linkedin.openhouse.optimizer.model.OperationStatusDto;
import com.linkedin.openhouse.optimizer.model.OperationTypeDto;
import com.linkedin.openhouse.optimizer.model.TableDto;
import com.linkedin.openhouse.optimizer.model.TableOperationDto;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class CadenceBasedStatsCollectionAnalyzerTest {

  // Mirrors the production defaults: 24h between successful collections; a failed run retries after
  // a shorter interval (1h) rather than waiting out the full success cadence.
  private static final Duration SUCCESS_INTERVAL = Duration.ofHours(24);
  private static final Duration FAILURE_INTERVAL = Duration.ofHours(1);
  private static final Duration STALE_TIMEOUT = Duration.ofHours(3);

  private CadenceBasedStatsCollectionAnalyzer analyzer;

  @BeforeEach
  void setUp() {
    analyzer =
        new CadenceBasedStatsCollectionAnalyzer(
            new CadencePolicy(SUCCESS_INTERVAL, FAILURE_INTERVAL, STALE_TIMEOUT));
  }

  @Test
  void operationType_isTableStatsCollection() {
    assertThat(analyzer.getOperationType()).isEqualTo(OperationTypeDto.TABLE_STATS_COLLECTION);
  }

  // --- isEnabled (opt-in) ---

  @Test
  void isEnabled_returnsTrue_whenPropertySet() {
    assertThat(analyzer.isEnabled(tableWithProperty(true))).isTrue();
  }

  @Test
  void isEnabled_returnsFalse_whenPropertyFalse() {
    assertThat(analyzer.isEnabled(tableWithProperty(false))).isFalse();
  }

  @Test
  void isEnabled_returnsFalse_whenTablePropertiesEmpty() {
    assertThat(analyzer.isEnabled(TableDto.builder().tableUuid("uuid").build())).isFalse();
  }

  @Test
  void shouldSchedule_noPriorOperation() {
    assertThat(analyzer.shouldSchedule(tableWithProperty(true), Optional.empty())).isTrue();
  }

  @Test
  void completionWithoutRetryTime_usesSuccessCadenceEvenAfterStaleTimeout() {
    assertThat(eligible(HistoryStatusDto.SUCCESS, SUCCESS_INTERVAL.minusMinutes(1), 4)).isFalse();
    assertThat(eligible(HistoryStatusDto.SUCCESS, SUCCESS_INTERVAL.plusMinutes(1), 4)).isTrue();
  }

  @Test
  void completionWithoutRetryTime_usesFailureBackoffAndCap() {
    assertThat(eligible(HistoryStatusDto.FAILED, FAILURE_INTERVAL.minusMinutes(1), 1)).isFalse();
    assertThat(eligible(HistoryStatusDto.FAILED, FAILURE_INTERVAL.plusMinutes(1), 1)).isTrue();
    assertThat(eligible(HistoryStatusDto.FAILED, Duration.ofMinutes(90), 2)).isTrue();
    assertThat(eligible(HistoryStatusDto.FAILED, Duration.ofHours(3), 3)).isFalse();
    assertThat(eligible(HistoryStatusDto.FAILED, Duration.ofHours(5), 3)).isTrue();
    assertThat(eligible(HistoryStatusDto.FAILED, Duration.ofHours(25), 10)).isTrue();
  }

  @Test
  void pendingAndUnsettledClaimsBlockScheduling() {
    assertThat(shouldSchedule(opWithStatus(OperationStatusDto.PENDING))).isFalse();
    assertThat(shouldSchedule(opWithStatus(OperationStatusDto.SCHEDULED))).isFalse();
    TableOperationDto oldPending =
        TableOperationDto.builder()
            .status(OperationStatusDto.PENDING)
            .scheduledAt(Instant.EPOCH)
            .build();
    assertThat(analyzer.isActiveOpTimedOut(oldPending)).isFalse();
  }

  @Test
  void submittedJobUsesStaleTimeout() {
    Instant deadline = Instant.now().minus(STALE_TIMEOUT);
    assertThat(
            analyzer.isActiveOpTimedOut(
                opScheduledAt(OperationStatusDto.SCHEDULED, deadline.minusSeconds(60))))
        .isTrue();
    assertThat(
            analyzer.isActiveOpTimedOut(
                opScheduledAt(OperationStatusDto.SCHEDULED, deadline.plusSeconds(60))))
        .isFalse();
  }

  @Test
  void claimWithoutJobIdUsesLaunchDeadline() {
    Instant deadline = Instant.now().minus(CadencePolicy.LAUNCH_DEADLINE);
    assertThat(analyzer.isActiveOpTimedOut(opClaimedAt(deadline.minusSeconds(60)))).isTrue();
    assertThat(analyzer.isActiveOpTimedOut(opClaimedAt(deadline.plusSeconds(60)))).isFalse();
  }

  @Test
  void expiryIsRecordedOnlyOnceAndGatesRetries() {
    TableOperationDto expired =
        opScheduledAtNextEligibleAt(
            OperationStatusDto.SCHEDULED,
            Instant.now().minus(Duration.ofHours(10)),
            Instant.now().plusSeconds(60));
    assertThat(analyzer.isActiveOpTimedOut(expired)).isFalse();
    assertThat(shouldSchedule(expired)).isFalse();
    assertThat(
            shouldSchedule(
                opScheduledAtNextEligibleAt(
                    OperationStatusDto.SCHEDULED, Instant.now(), Instant.now().minusSeconds(60))))
        .isTrue();
  }

  @Test
  void nextEligibleAt_usesOutcomeAndAttemptCount() {
    Instant from = Instant.now();
    assertThat(analyzer.nextEligibleAt(from, true, 4)).isEqualTo(from.plus(SUCCESS_INTERVAL));
    assertThat(analyzer.nextEligibleAt(from, false, 1)).isEqualTo(from.plus(FAILURE_INTERVAL));
    assertThat(analyzer.nextEligibleAt(from, false, 3)).isEqualTo(from.plus(Duration.ofHours(4)));
  }

  private boolean eligible(HistoryStatusDto outcome, Duration age, int attempts) {
    Instant completedAt = Instant.now().minus(age);
    TableOperationDto op =
        TableOperationDto.builder()
            .status(OperationStatusDto.SCHEDULED)
            .scheduledAt(completedAt.minus(STALE_TIMEOUT))
            .outcome(outcome)
            .completedAt(completedAt)
            .attempts(attempts)
            .build();
    assertThat(analyzer.isActiveOpTimedOut(op)).isFalse();
    return shouldSchedule(op);
  }

  private boolean shouldSchedule(TableOperationDto op) {
    return analyzer.shouldSchedule(tableWithProperty(true), Optional.of(op));
  }

  private TableDto tableWithProperty(boolean enabled) {
    return TableDto.builder()
        .tableUuid("test-uuid")
        .databaseName("db1")
        .tableId("tbl1")
        .tableProperties(
            Map.of(
                CadenceBasedStatsCollectionAnalyzer.STATS_ENABLED_PROPERTY,
                Boolean.toString(enabled)))
        .build();
  }

  private TableOperationDto opWithStatus(OperationStatusDto status) {
    return TableOperationDto.builder().status(status).build();
  }

  private TableOperationDto opScheduledAt(OperationStatusDto status, Instant scheduledAt) {
    return TableOperationDto.builder()
        .status(status)
        .scheduledAt(scheduledAt)
        .jobId("job-1")
        .build();
  }

  /** A SCHEDULED op whose job request failed: the scheduler claimed it but wrote no job id. */
  private TableOperationDto opClaimedAt(Instant scheduledAt) {
    return TableOperationDto.builder()
        .status(OperationStatusDto.SCHEDULED)
        .scheduledAt(scheduledAt)
        .build();
  }

  private TableOperationDto opScheduledAtNextEligibleAt(
      OperationStatusDto status, Instant scheduledAt, Instant nextEligibleAt) {
    return TableOperationDto.builder()
        .status(status)
        .scheduledAt(scheduledAt)
        .nextEligibleAt(nextEligibleAt)
        .build();
  }
}
