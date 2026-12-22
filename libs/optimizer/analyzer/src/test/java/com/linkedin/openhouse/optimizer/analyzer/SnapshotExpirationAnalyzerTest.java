package com.linkedin.openhouse.optimizer.analyzer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.when;

import com.linkedin.openhouse.optimizer.model.HistoryStatusDto;
import com.linkedin.openhouse.optimizer.model.OperationStatusDto;
import com.linkedin.openhouse.optimizer.model.OperationTypeDto;
import com.linkedin.openhouse.optimizer.model.SnapshotExpirationDto;
import com.linkedin.openhouse.optimizer.model.TableDto;
import com.linkedin.openhouse.optimizer.model.TableOperationDto;
import com.linkedin.openhouse.optimizer.model.TableOperationsHistoryDto;
import com.linkedin.openhouse.optimizer.repository.SnapshotExpirationRepository;
import java.time.Duration;
import java.time.Instant;
import java.util.Optional;
import java.util.Set;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class SnapshotExpirationAnalyzerTest {
  private static final String UUID = "uuid-1";
  private static final TableDto TABLE =
      TableDto.builder().tableUuid(UUID).databaseName("db1").tableId("tbl1").build();

  @Mock private SnapshotExpirationRepository assessments;

  private SnapshotExpirationAnalyzer analyzer;

  @BeforeEach
  void setUp() {
    analyzer = analyzer(Set.of("db1"), Duration.ofHours(72), Duration.ofHours(12));
  }

  @Test
  void runsOnlyOnOwnedDatabases() {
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
    when(assessments.findById(UUID)).thenReturn(Optional.empty());

    assertThat(shouldSchedule(Optional.empty(), Optional.empty())).isFalse();
  }

  @Test
  void tableWaitingForADueTimeIsNotScheduled() {
    assess(null, Instant.now().plus(Duration.ofHours(5)));

    assertThat(shouldSchedule(Optional.empty(), Optional.empty())).isFalse();
  }

  @Test
  void removableWorkIsScheduled() {
    assess(Instant.now().minus(Duration.ofMinutes(5)), null);

    assertThat(shouldSchedule(Optional.empty(), Optional.empty())).isTrue();
  }

  @Test
  void dueTimePassedWithoutACommitIsScheduled() {
    assess(null, Instant.now().minus(Duration.ofMinutes(5)));

    assertThat(shouldSchedule(Optional.empty(), Optional.empty())).isTrue();
  }

  @Test
  void queuedAttemptBlocksAnother() {
    assess(Instant.now().minus(Duration.ofHours(60)), null);
    TableOperationDto pending =
        TableOperationDto.builder().status(OperationStatusDto.PENDING).build();

    assertThat(shouldSchedule(Optional.of(pending), Optional.empty())).isFalse();
  }

  @Test
  void neverRunsWithinTwelveHoursOfASuccessEvenWhenAtRisk() {
    Instant now = Instant.now();
    assess(now.minus(Duration.ofHours(60)), null);

    assertThat(
            shouldSchedule(
                Optional.of(
                    completed(now.minus(Duration.ofHours(13)), now.plus(Duration.ofHours(1)))),
                Optional.of(history(HistoryStatusDto.SUCCESS, now.minus(Duration.ofHours(11))))))
        .isFalse();
    assertThat(
            shouldSchedule(
                Optional.of(
                    completed(now.minus(Duration.ofHours(14)), now.minus(Duration.ofHours(1)))),
                Optional.of(history(HistoryStatusDto.SUCCESS, now.minus(Duration.ofHours(13))))))
        .isTrue();
  }

  @Test
  void workDueSinceTheWarningOverridesTheFailureBackoff() {
    Instant now = Instant.now();
    assess(now.minus(Duration.ofHours(49)), null);
    TableOperationDto failedWithBackoff =
        completed(now.minus(Duration.ofHours(1)), now.plus(Duration.ofHours(5)));

    assertThat(
            shouldSchedule(
                Optional.of(failedWithBackoff),
                Optional.of(history(HistoryStatusDto.FAILED, now.minus(Duration.ofMinutes(30))))))
        .isTrue();
  }

  @Test
  void failureBackoffDefersWorkNotYetAtRisk() {
    Instant now = Instant.now();
    assess(now.minus(Duration.ofHours(2)), null);

    assertThat(
            shouldSchedule(
                Optional.of(
                    completed(now.minus(Duration.ofHours(1)), now.plus(Duration.ofHours(1)))),
                Optional.of(history(HistoryStatusDto.FAILED, now.minus(Duration.ofMinutes(30))))))
        .isFalse();
  }

  @Test
  void refusesKnobsThatCannotMeetTheDeadline() {
    assertThatThrownBy(() -> analyzer(Set.of("db1"), Duration.ofHours(73), Duration.ofHours(12)))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> analyzer(Set.of("db1"), Duration.ofHours(72), Duration.ofHours(24)))
        .isInstanceOf(IllegalArgumentException.class);
  }

  private SnapshotExpirationAnalyzer analyzer(
      Set<String> ownedDatabases, Duration deadline, Duration minInterval) {
    return new SnapshotExpirationAnalyzer(
        assessments,
        ownedDatabases,
        deadline,
        Duration.ofHours(48),
        minInterval,
        Duration.ofHours(1),
        3,
        Duration.ofHours(6),
        Duration.ofHours(12));
  }

  private boolean shouldSchedule(
      Optional<TableOperationDto> currentOp, Optional<TableOperationsHistoryDto> latestHistory) {
    return analyzer.shouldSchedule(TABLE, currentOp, latestHistory, 0);
  }

  private void assess(Instant expirableSince, Instant nextDueAt) {
    Instant now = Instant.now();
    when(assessments.findById(UUID))
        .thenReturn(
            Optional.of(
                SnapshotExpirationDto.builder()
                    .tableUuid(UUID)
                    .databaseName("db1")
                    .tableName("tbl1")
                    .metadataUpdatedAt(now)
                    .assessedAt(now)
                    .expirableSince(expirableSince)
                    .nextDueAt(nextDueAt)
                    .build()
                    .toRow()));
  }

  private static TableOperationDto completed(Instant scheduledAt, Instant nextEligibleAt) {
    return TableOperationDto.builder()
        .tableUuid(UUID)
        .operationType(OperationTypeDto.SNAPSHOT_EXPIRATION)
        .status(OperationStatusDto.SCHEDULED)
        .scheduledAt(scheduledAt)
        .nextEligibleAt(nextEligibleAt)
        .build();
  }

  private static TableOperationsHistoryDto history(HistoryStatusDto status, Instant completedAt) {
    return TableOperationsHistoryDto.builder()
        .tableUuid(UUID)
        .operationType(OperationTypeDto.SNAPSHOT_EXPIRATION)
        .status(status)
        .completedAt(completedAt)
        .build();
  }
}
