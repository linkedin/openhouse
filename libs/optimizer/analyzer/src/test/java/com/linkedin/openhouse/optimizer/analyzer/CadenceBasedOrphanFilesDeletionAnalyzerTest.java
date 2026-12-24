package com.linkedin.openhouse.optimizer.analyzer;

import static org.assertj.core.api.Assertions.assertThat;

import com.linkedin.openhouse.optimizer.model.HistoryStatusDto;
import com.linkedin.openhouse.optimizer.model.OperationStatusDto;
import com.linkedin.openhouse.optimizer.model.TableDto;
import com.linkedin.openhouse.optimizer.model.TableOperationDto;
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

  // --- isEnabled ---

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
    TableDto table = TableDto.builder().tableUuid("uuid").build();
    assertThat(analyzer.isEnabled(table)).isFalse();
  }

  // --- replica policy ---

  @Test
  void runsOnReplica_isTrue_soOfdRunsOnReplicaTablesLikeLegacy() {
    // OFD must run on replicas (it only deletes unreferenced storage files, and the primary's OFD
    // cleans only the primary's storage). This mirrors the legacy jobs scheduler, where OFD is not
    // gated by isPrimary(). Guards against a regression back to the default (skip on replica).
    assertThat(analyzer.runsOnReplica()).isTrue();
  }

  @Test
  void shouldSchedule_whenMissingOrCanceledButNotWhenActive() {
    TableDto table = tableWithProperty(true);
    assertThat(analyzer.shouldSchedule(table, Optional.empty())).isTrue();
    assertThat(
            analyzer.shouldSchedule(table, Optional.of(opWithStatus(OperationStatusDto.CANCELED))))
        .isTrue();
    assertThat(
            analyzer.shouldSchedule(table, Optional.of(opWithStatus(OperationStatusDto.PENDING))))
        .isFalse();
    assertThat(
            analyzer.shouldSchedule(table, Optional.of(opWithStatus(OperationStatusDto.SCHEDULED))))
        .isFalse();
  }

  @Test
  void shouldSchedule_appliesCooldownToCompletedOperationsWithoutRetryTime() {
    assertThat(eligible(HistoryStatusDto.SUCCESS, TEST_SUCCESS_INTERVAL.minusMinutes(1))).isFalse();
    assertThat(eligible(HistoryStatusDto.SUCCESS, TEST_SUCCESS_INTERVAL.plusMinutes(1))).isTrue();
    assertThat(eligible(HistoryStatusDto.FAILED, TEST_FAILURE_INTERVAL.minusMinutes(1))).isFalse();
    assertThat(eligible(HistoryStatusDto.FAILED, TEST_FAILURE_INTERVAL.plusMinutes(1))).isTrue();
  }

  @Test
  void submittedJobUsesOfdStaleTimeout() {
    Instant deadline = Instant.now().minus(TEST_STALE_TIMEOUT);
    assertThat(
            analyzer.isActiveOpTimedOut(
                opScheduledAt(OperationStatusDto.SCHEDULED, deadline.minusSeconds(60))))
        .isTrue();
    assertThat(
            analyzer.isActiveOpTimedOut(
                opScheduledAt(OperationStatusDto.SCHEDULED, deadline.plusSeconds(60))))
        .isFalse();
  }

  private boolean eligible(HistoryStatusDto outcome, Duration age) {
    Instant completedAt = Instant.now().minus(age);
    TableOperationDto op =
        TableOperationDto.builder()
            .status(OperationStatusDto.SCHEDULED)
            .scheduledAt(completedAt.minus(TEST_STALE_TIMEOUT))
            .outcome(outcome)
            .completedAt(completedAt)
            .attempts(1)
            .build();
    assertThat(analyzer.isActiveOpTimedOut(op)).isFalse();
    return analyzer.shouldSchedule(tableWithProperty(true), Optional.of(op));
  }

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
    return TableOperationDto.builder()
        .status(status)
        .scheduledAt(scheduledAt)
        .jobId("job-1")
        .build();
  }
}
