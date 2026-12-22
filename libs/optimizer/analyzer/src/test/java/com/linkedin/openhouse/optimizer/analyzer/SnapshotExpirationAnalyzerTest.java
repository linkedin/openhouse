package com.linkedin.openhouse.optimizer.analyzer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.linkedin.openhouse.optimizer.model.HistoryStatusDto;
import com.linkedin.openhouse.optimizer.model.OperationStatusDto;
import com.linkedin.openhouse.optimizer.model.OperationTypeDto;
import com.linkedin.openhouse.optimizer.model.TableDto;
import com.linkedin.openhouse.optimizer.model.TableOperationDto;
import com.linkedin.openhouse.optimizer.model.TableOperationsHistoryDto;
import com.linkedin.openhouse.optimizer.model.TableStatsDto;
import com.linkedin.openhouse.optimizer.model.TableStatsDto.Snapshot;
import com.linkedin.openhouse.optimizer.model.TableStatsDto.SnapshotRef;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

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
  void runsOnlyInListedDatabases() throws InvalidSnapshotExpirationConfigException {
    TableDto other = TABLE.toBuilder().databaseName("db2").build();

    assertThat(analyzer.isEnabled(TABLE)).isTrue();
    assertThat(analyzer.isEnabled(other)).isFalse();
    assertThat(analyzer(Set.of("*"), Duration.ofHours(72), Duration.ofHours(12)).isEnabled(other))
        .isTrue();
  }

  @Test
  void enabledBeanRunsOnlyInTheListedDatabases() {
    new ApplicationContextRunner()
        .withUserConfiguration(SnapshotExpirationAnalyzer.class)
        .withPropertyValues(
            "analyzer.snapshot-expiration.enabled=true", "snapshot-expiration.databases=db1, db2")
        .run(
            context -> {
              SnapshotExpirationAnalyzer enabled =
                  context.getBean(SnapshotExpirationAnalyzer.class);
              assertThat(enabled.isEnabled(TABLE.toBuilder().databaseName("db2").build())).isTrue();
              assertThat(enabled.isEnabled(TABLE.toBuilder().databaseName("db3").build()))
                  .isFalse();
            });
  }

  @Test
  void appendOnlyTableIsNotScheduled() {
    Instant now = Instant.now();
    TableDto table =
        TABLE
            .toBuilder()
            .stats(
                TableStatsDto.builder()
                    .snapshots(
                        List.of(
                            Snapshot.builder()
                                .snapshotId(1)
                                .parentId(Optional.empty())
                                .committedAt(now.minus(Duration.ofDays(30)))
                                .operation(Optional.of("append"))
                                .build(),
                            Snapshot.builder()
                                .snapshotId(2)
                                .parentId(Optional.of(1L))
                                .committedAt(now.minus(Duration.ofDays(20)))
                                .operation(Optional.of("append"))
                                .build()))
                    .refs(List.of(main(2)))
                    .build())
            .build();

    assertThat(analyzer.shouldSchedule(table, Optional.empty(), Optional.empty(), 0)).isFalse();
  }

  @Test
  void deletedDataNotYetRemovableIsNotScheduled() {
    TableDto table = deletedDataRemovableAt(Instant.now().plus(Duration.ofHours(5)));

    assertThat(analyzer.shouldSchedule(table, Optional.empty(), Optional.empty(), 0)).isFalse();
  }

  @Test
  void removableDeletedDataIsScheduled() {
    TableDto table = deletedDataRemovableAt(Instant.now().minus(Duration.ofMinutes(5)));

    assertThat(analyzer.shouldSchedule(table, Optional.empty(), Optional.empty(), 0)).isTrue();
  }

  @Test
  void queuedAttemptBlocksAnother() {
    TableDto table = deletedDataRemovableAt(Instant.now().minus(Duration.ofHours(60)));
    TableOperationDto pending =
        TableOperationDto.builder().status(OperationStatusDto.PENDING).build();

    assertThat(analyzer.shouldSchedule(table, Optional.of(pending), Optional.empty(), 0)).isFalse();
  }

  @Test
  void submittedAttemptWithoutOutcomeBlocksAnotherEvenWhenAtRisk() {
    Instant now = Instant.now();
    TableDto table = deletedDataRemovableAt(now.minus(Duration.ofHours(60)));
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
    TableDto table = deletedDataRemovableAt(now.minus(Duration.ofHours(60)));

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
    TableDto table = deletedDataRemovableAt(now.minus(Duration.ofHours(49)));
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
    TableDto table = deletedDataRemovableAt(now.minus(Duration.ofHours(2)));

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
      Set<String> databases, Duration deadline, Duration minInterval)
      throws InvalidSnapshotExpirationConfigException {
    return new SnapshotExpirationAnalyzer(
        databases,
        deadline,
        Duration.ofHours(48),
        minInterval,
        Duration.ofHours(1),
        3,
        Duration.ofHours(6),
        Duration.ofHours(12));
  }

  /**
   * A table on whose {@code main} a delete follows an append, so the append becomes removable,
   * exposing deleted data, at {@code removableAt}: three days, the default age limit, after its
   * commit.
   */
  private static TableDto deletedDataRemovableAt(Instant removableAt) {
    Instant appendedAt = removableAt.minus(Duration.ofDays(3));
    return TABLE
        .toBuilder()
        .stats(
            TableStatsDto.builder()
                .snapshots(
                    List.of(
                        Snapshot.builder()
                            .snapshotId(1)
                            .parentId(Optional.empty())
                            .committedAt(appendedAt)
                            .operation(Optional.of("append"))
                            .build(),
                        Snapshot.builder()
                            .snapshotId(2)
                            .parentId(Optional.of(1L))
                            .committedAt(appendedAt.plus(Duration.ofMinutes(1)))
                            .operation(Optional.of("delete"))
                            .build()))
                .refs(List.of(main(2)))
                .build())
        .build();
  }

  private static SnapshotRef main(long snapshotId) {
    return SnapshotRef.builder()
        .name("main")
        .snapshotId(snapshotId)
        .branch(true)
        .maxRefAgeMillis(Optional.empty())
        .maxSnapshotAgeMillis(Optional.empty())
        .minSnapshotsToKeep(Optional.empty())
        .build();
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
