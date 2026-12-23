package com.linkedin.openhouse.optimizer.analyzer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.linkedin.openhouse.optimizer.model.HistoryStatusDto;
import com.linkedin.openhouse.optimizer.model.OperationStatusDto;
import com.linkedin.openhouse.optimizer.model.OperationTypeDto;
import com.linkedin.openhouse.optimizer.model.TableDto;
import com.linkedin.openhouse.optimizer.model.TableOperationDto;
import com.linkedin.openhouse.optimizer.model.TableOperationsHistoryDto;
import java.time.Duration;
import java.time.Instant;
import java.util.Optional;
import java.util.Set;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

class SnapshotExpirationAnalyzerTest {
  private static final String UUID = "uuid-1";
  private static final TableDto TABLE =
      TableDto.builder()
          .tableUuid(UUID)
          .databaseName("db1")
          .tableId("tbl1")
          .updatedAt(Instant.parse("2026-01-01T00:00:00Z"))
          .build();

  private SnapshotExpirationAnalyzer analyzer;

  @BeforeEach
  void setUp() throws InvalidSnapshotExpirationConfigException {
    analyzer =
        new SnapshotExpirationAnalyzer(
            Set.of("db1"),
            Duration.ofHours(60),
            Duration.ofHours(72),
            Duration.ofHours(12),
            Duration.ofHours(1),
            3,
            Duration.ofHours(6),
            Duration.ofHours(12));
  }

  @Test
  void tableThatNeverRanIsQueued() {
    assertThat(analyzer.shouldSchedule(TABLE, Optional.empty(), Optional.empty(), 0)).isTrue();
  }

  @Test
  void tableCommittedSinceTheLastSuccessIsQueued() {
    Instant now = Instant.now();
    TableDto table = TABLE.toBuilder().updatedAt(now.minus(Duration.ofHours(1))).build();

    assertThat(
            analyzer.shouldSchedule(
                table, Optional.empty(), Optional.of(success(now.minus(Duration.ofHours(13)))), 0))
        .isTrue();
  }

  @Test
  void tableWithoutACommitIsNotQueued59HoursAfterTheLastSuccess() {
    Instant now = Instant.now();
    TableDto table = TABLE.toBuilder().updatedAt(now.minus(Duration.ofHours(80))).build();

    assertThat(
            analyzer.shouldSchedule(
                table, Optional.empty(), Optional.of(success(now.minus(Duration.ofHours(59)))), 0))
        .isFalse();
  }

  @Test
  void tableWithoutACommitIsQueued60HoursAfterTheLastSuccess() {
    Instant now = Instant.now();
    TableDto table = TABLE.toBuilder().updatedAt(now.minus(Duration.ofHours(80))).build();

    assertThat(
            analyzer.shouldSchedule(
                table, Optional.empty(), Optional.of(success(now.minus(Duration.ofHours(60)))), 0))
        .isTrue();
  }

  @Test
  void tableWhoseLastAttemptFailedIsNotQueuedWithinTheFailureRetryInterval() {
    TableOperationsHistoryDto failure =
        TableOperationsHistoryDto.builder()
            .id("op-1")
            .tableUuid(UUID)
            .operationType(OperationTypeDto.SNAPSHOT_EXPIRATION)
            .status(HistoryStatusDto.FAILED)
            .completedAt(Instant.now().minus(Duration.ofMinutes(30)))
            .build();

    assertThat(analyzer.shouldSchedule(TABLE, Optional.empty(), Optional.of(failure), 1)).isFalse();
  }

  @Test
  void tableWhoseLastAttemptFailedIsQueuedAfterTheFailureRetryInterval() {
    TableOperationsHistoryDto failure =
        TableOperationsHistoryDto.builder()
            .id("op-1")
            .tableUuid(UUID)
            .operationType(OperationTypeDto.SNAPSHOT_EXPIRATION)
            .status(HistoryStatusDto.FAILED)
            .completedAt(Instant.now().minus(Duration.ofHours(2)))
            .build();

    assertThat(analyzer.shouldSchedule(TABLE, Optional.empty(), Optional.of(failure), 1)).isTrue();
  }

  @Test
  void tableCommittedSinceTheLastSuccessIsNotQueuedWithin12HoursOfIt() {
    Instant now = Instant.now();
    TableDto table = TABLE.toBuilder().updatedAt(now.minus(Duration.ofHours(1))).build();

    assertThat(
            analyzer.shouldSchedule(
                table, Optional.empty(), Optional.of(success(now.minus(Duration.ofHours(11)))), 0))
        .isFalse();
  }

  @Test
  void tableWithAnAttemptInFlightIsNotQueued() {
    Instant now = Instant.now();
    TableOperationDto pending =
        TableOperationDto.builder()
            .id("op-2")
            .tableUuid(UUID)
            .operationType(OperationTypeDto.SNAPSHOT_EXPIRATION)
            .status(OperationStatusDto.PENDING)
            .build();

    assertThat(
            analyzer.shouldSchedule(
                TABLE,
                Optional.of(pending),
                Optional.of(success(now.minus(Duration.ofHours(80)))),
                0))
        .isFalse();
  }

  @Test
  void runsOnlyInListedDatabases() throws InvalidSnapshotExpirationConfigException {
    TableDto other = TABLE.toBuilder().databaseName("db2").build();
    SnapshotExpirationAnalyzer allDatabases =
        new SnapshotExpirationAnalyzer(
            Set.of("*"),
            Duration.ofHours(60),
            Duration.ofHours(72),
            Duration.ofHours(12),
            Duration.ofHours(1),
            3,
            Duration.ofHours(6),
            Duration.ofHours(12));

    assertThat(analyzer.isEnabled(TABLE)).isTrue();
    assertThat(analyzer.isEnabled(other)).isFalse();
    assertThat(allDatabases.isEnabled(other)).isTrue();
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
  void refusesADeadlineOver72Hours() {
    assertThatThrownBy(
            () ->
                new SnapshotExpirationAnalyzer(
                    Set.of("db1"),
                    Duration.ofHours(60),
                    Duration.ofHours(73),
                    Duration.ofHours(12),
                    Duration.ofHours(1),
                    3,
                    Duration.ofHours(6),
                    Duration.ofHours(12)))
        .isExactlyInstanceOf(InvalidSnapshotExpirationConfigException.class);
  }

  @Test
  void refusesABackstopNotShorterThanTheDeadline() {
    assertThatThrownBy(
            () ->
                new SnapshotExpirationAnalyzer(
                    Set.of("db1"),
                    Duration.ofHours(72),
                    Duration.ofHours(72),
                    Duration.ofHours(12),
                    Duration.ofHours(1),
                    3,
                    Duration.ofHours(6),
                    Duration.ofHours(12)))
        .isExactlyInstanceOf(InvalidSnapshotExpirationConfigException.class);
  }

  @Test
  void refusesAMinimumIntervalNotShorterThanTheDeadline() {
    assertThatThrownBy(
            () ->
                new SnapshotExpirationAnalyzer(
                    Set.of("db1"),
                    Duration.ofHours(60),
                    Duration.ofHours(72),
                    Duration.ofHours(72),
                    Duration.ofHours(1),
                    3,
                    Duration.ofHours(6),
                    Duration.ofHours(12)))
        .isExactlyInstanceOf(InvalidSnapshotExpirationConfigException.class);
  }

  @Test
  void refusesAFailureBackoffCapNotShorterThanTheDeadline() {
    assertThatThrownBy(
            () ->
                new SnapshotExpirationAnalyzer(
                    Set.of("db1"),
                    Duration.ofHours(60),
                    Duration.ofHours(72),
                    Duration.ofHours(12),
                    Duration.ofHours(1),
                    3,
                    Duration.ofHours(72),
                    Duration.ofHours(12)))
        .isExactlyInstanceOf(InvalidSnapshotExpirationConfigException.class);
  }

  private static TableOperationsHistoryDto success(Instant completedAt) {
    return TableOperationsHistoryDto.builder()
        .id("op-1")
        .tableUuid(UUID)
        .operationType(OperationTypeDto.SNAPSHOT_EXPIRATION)
        .status(HistoryStatusDto.SUCCESS)
        .completedAt(completedAt)
        .build();
  }
}
