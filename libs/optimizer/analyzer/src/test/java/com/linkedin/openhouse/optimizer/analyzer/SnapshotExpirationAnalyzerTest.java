package com.linkedin.openhouse.optimizer.analyzer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.linkedin.openhouse.optimizer.model.HistoryStatusDto;
import com.linkedin.openhouse.optimizer.model.OperationStatusDto;
import com.linkedin.openhouse.optimizer.model.OperationTypeDto;
import com.linkedin.openhouse.optimizer.model.SnapshotExpirationDto;
import com.linkedin.openhouse.optimizer.model.TableDto;
import com.linkedin.openhouse.optimizer.model.TableOperationDto;
import com.linkedin.openhouse.optimizer.model.TableOperationsHistoryDto;
import java.time.Duration;
import java.time.Instant;
import java.util.Optional;
import java.util.Set;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class SnapshotExpirationAnalyzerTest {
  private static final String UUID = "uuid-1";
  private static final TableDto TABLE =
      TableDto.builder().tableUuid(UUID).databaseName("db1").tableId("tbl1").build();

  private SnapshotExpirationAnalyzer analyzer;

  @BeforeEach
  void setUp() throws InvalidSnapshotExpirationConfigException {
    analyzer = analyzer(Set.of("db1"), Duration.ofHours(72), Duration.ofHours(12));
  }

  @Test
  void runsOnlyOnOwnedDatabases() throws InvalidSnapshotExpirationConfigException {
    TableDto other = TABLE.toBuilder().databaseName("db2").build();

    assertThat(analyzer.isEnabled(TABLE)).isTrue();
    assertThat(analyzer.isEnabled(other)).isFalse();
    assertThat(analyzer(Set.of("*"), Duration.ofHours(72), Duration.ofHours(12)).isEnabled(other))
        .isTrue();
  }

  @Test
  void isNotPartOfTheFullScan() {
    assertThat(analyzer.analyzedByFullScan()).isFalse();
  }

  @Test
  void tableWithoutAssessmentIsNotScheduled() {
    assertThat(analyzer.shouldSchedule(TABLE, Optional.empty(), Optional.empty(), 0)).isFalse();
  }

  @Test
  void tableWaitingForADueTimeIsNotScheduled() {
    TableDto table = assessed(null, Instant.now().plus(Duration.ofHours(5)));

    assertThat(analyzer.shouldSchedule(table, Optional.empty(), Optional.empty(), 0)).isFalse();
  }

  @Test
  void removableWorkIsScheduled() {
    TableDto table = assessed(Instant.now().minus(Duration.ofMinutes(5)), null);

    assertThat(analyzer.shouldSchedule(table, Optional.empty(), Optional.empty(), 0)).isTrue();
  }

  @Test
  void dueTimePassedWithoutACommitIsScheduled() {
    TableDto table = assessed(null, Instant.now().minus(Duration.ofMinutes(5)));

    assertThat(analyzer.shouldSchedule(table, Optional.empty(), Optional.empty(), 0)).isTrue();
  }

  @Test
  void queuedAttemptBlocksAnother() {
    TableDto table = assessed(Instant.now().minus(Duration.ofHours(60)), null);
    TableOperationDto pending =
        TableOperationDto.builder().status(OperationStatusDto.PENDING).build();

    assertThat(analyzer.shouldSchedule(table, Optional.of(pending), Optional.empty(), 0)).isFalse();
  }

  @Test
  void submittedAttemptWithoutOutcomeBlocksAnotherEvenWhenAtRisk() {
    Instant now = Instant.now();
    TableDto table = assessed(now.minus(Duration.ofHours(60)), null);
    TableOperationDto submitted =
        TableOperationDto.builder()
            .tableUuid(UUID)
            .operationType(OperationTypeDto.SNAPSHOT_EXPIRATION)
            .status(OperationStatusDto.SCHEDULED)
            .scheduledAt(now.minus(Duration.ofHours(1)))
            .build();

    assertThat(analyzer.shouldSchedule(table, Optional.of(submitted), Optional.empty(), 0))
        .isFalse();
  }

  @Test
  void neverRunsWithinTwelveHoursOfASuccessEvenWhenAtRisk() {
    Instant now = Instant.now();
    TableDto table = assessed(now.minus(Duration.ofHours(60)), null);

    assertThat(
            analyzer.shouldSchedule(
                table,
                Optional.of(
                    completed(
                        "op-1", now.minus(Duration.ofHours(13)), now.plus(Duration.ofHours(1)))),
                Optional.of(
                    history("op-1", HistoryStatusDto.SUCCESS, now.minus(Duration.ofHours(11)))),
                0))
        .isFalse();
    assertThat(
            analyzer.shouldSchedule(
                table,
                Optional.of(
                    completed(
                        "op-1", now.minus(Duration.ofHours(14)), now.minus(Duration.ofHours(1)))),
                Optional.of(
                    history("op-1", HistoryStatusDto.SUCCESS, now.minus(Duration.ofHours(13)))),
                0))
        .isTrue();
  }

  @Test
  void workDueSinceTheWarningOverridesTheFailureBackoff() {
    Instant now = Instant.now();
    TableDto table = assessed(now.minus(Duration.ofHours(49)), null);
    TableOperationDto failedWithBackoff =
        completed("op-1", now.minus(Duration.ofHours(1)), now.plus(Duration.ofHours(5)));

    assertThat(
            analyzer.shouldSchedule(
                table,
                Optional.of(failedWithBackoff),
                Optional.of(
                    history("op-1", HistoryStatusDto.FAILED, now.minus(Duration.ofMinutes(30)))),
                0))
        .isTrue();
  }

  @Test
  void failureBackoffDefersWorkNotYetAtRisk() {
    Instant now = Instant.now();
    TableDto table = assessed(now.minus(Duration.ofHours(2)), null);

    assertThat(
            analyzer.shouldSchedule(
                table,
                Optional.of(
                    completed(
                        "op-1", now.minus(Duration.ofHours(1)), now.plus(Duration.ofHours(1)))),
                Optional.of(
                    history("op-1", HistoryStatusDto.FAILED, now.minus(Duration.ofMinutes(30)))),
                0))
        .isFalse();
  }

  @Test
  void refusesKnobsThatCannotMeetTheDeadline() {
    assertThatThrownBy(() -> analyzer(Set.of("db1"), Duration.ofHours(73), Duration.ofHours(12)))
        .isExactlyInstanceOf(InvalidSnapshotExpirationConfigException.class);
    assertThatThrownBy(() -> analyzer(Set.of("db1"), Duration.ofHours(72), Duration.ofHours(24)))
        .isExactlyInstanceOf(InvalidSnapshotExpirationConfigException.class);
  }

  @Test
  void refusesAStaleTimeoutThatDoesNotFitBetweenWarningAndDeadline() {
    assertThatThrownBy(
            () ->
                new SnapshotExpirationAnalyzer(
                    Set.of("db1"),
                    Duration.ofHours(72),
                    Duration.ofHours(48),
                    Duration.ofHours(12),
                    Duration.ofHours(1),
                    3,
                    Duration.ofHours(6),
                    Duration.ofHours(24)))
        .isExactlyInstanceOf(InvalidSnapshotExpirationConfigException.class);
  }

  @Test
  void refusesAFailureBackoffCapThatDoesNotFitBetweenWarningAndDeadline() {
    assertThatThrownBy(
            () ->
                new SnapshotExpirationAnalyzer(
                    Set.of("db1"),
                    Duration.ofHours(72),
                    Duration.ofHours(48),
                    Duration.ofHours(12),
                    Duration.ofHours(1),
                    3,
                    Duration.ofHours(24),
                    Duration.ofHours(12)))
        .isExactlyInstanceOf(InvalidSnapshotExpirationConfigException.class);
  }

  private static SnapshotExpirationAnalyzer analyzer(
      Set<String> ownedDatabases, Duration deadline, Duration minInterval)
      throws InvalidSnapshotExpirationConfigException {
    return new SnapshotExpirationAnalyzer(
        ownedDatabases,
        deadline,
        Duration.ofHours(48),
        minInterval,
        Duration.ofHours(1),
        3,
        Duration.ofHours(6),
        Duration.ofHours(12));
  }

  private static TableDto assessed(Instant expirableSince, Instant nextDueAt) {
    Instant now = Instant.now();
    return TABLE.withSnapshotExpiration(
        SnapshotExpirationDto.builder()
            .tableUuid(UUID)
            .databaseName("db1")
            .tableName("tbl1")
            .metadataUpdatedAt(now)
            .assessedAt(now)
            .expirableSince(expirableSince)
            .nextDueAt(nextDueAt)
            .build());
  }

  private static TableOperationDto completed(
      String id, Instant scheduledAt, Instant nextEligibleAt) {
    return TableOperationDto.builder()
        .id(id)
        .tableUuid(UUID)
        .operationType(OperationTypeDto.SNAPSHOT_EXPIRATION)
        .status(OperationStatusDto.SCHEDULED)
        .scheduledAt(scheduledAt)
        .nextEligibleAt(nextEligibleAt)
        .build();
  }

  private static TableOperationsHistoryDto history(
      String id, HistoryStatusDto status, Instant completedAt) {
    return TableOperationsHistoryDto.builder()
        .id(id)
        .tableUuid(UUID)
        .operationType(OperationTypeDto.SNAPSHOT_EXPIRATION)
        .status(status)
        .completedAt(completedAt)
        .build();
  }
}
