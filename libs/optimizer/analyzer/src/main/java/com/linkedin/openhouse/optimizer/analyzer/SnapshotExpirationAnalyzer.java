package com.linkedin.openhouse.optimizer.analyzer;

import com.linkedin.openhouse.optimizer.model.HistoryStatusDto;
import com.linkedin.openhouse.optimizer.model.OperationTypeDto;
import com.linkedin.openhouse.optimizer.model.SnapshotExpirationDto;
import com.linkedin.openhouse.optimizer.model.TableDto;
import com.linkedin.openhouse.optimizer.model.TableOperationDto;
import com.linkedin.openhouse.optimizer.model.TableOperationsHistoryDto;
import com.linkedin.openhouse.optimizer.model.TableStatsDto;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

/**
 * Decides when to run snapshot expiration (SE) on a table.
 *
 * <p>SE has work when the table's latest assessment, read from its snapshot list, shows deleted
 * data still reachable through a removable snapshot, branch or tag: now, or at a recorded due time
 * that has passed. The caller carries that assessment on the table's stats. A table without such
 * data is never scheduled. The table is evaluated after each commit and, through {@link
 * SnapshotExpirationDueRunner}, when a due time passes without a commit; the periodic full scan
 * skips it.
 *
 * <p>SE never runs on a table within {@code min-interval-hours} (12) of its last successful run.
 * Once due, a table has a deadline: everything removable must be removed within {@code
 * snapshot-expiration.deadline-hours} (at most 72) of becoming removable. After failures SE backs
 * off, but once the work has been due for {@code warning-hours} the backoff gives way: the table is
 * scheduled as soon as no attempt is in flight and the minimum interval allows, and each evaluation
 * logs it as at risk for a human to look at.
 *
 * <p>A successful run that leaves work which was already due when the run was submitted did not
 * remove what it should have. The table still waits the minimum interval, and each evaluation logs
 * it for a human to look at.
 *
 * <p>SE runs only on primary tables in databases listed in {@code
 * snapshot-expiration.owned-databases} ({@code *} for all), so a database moves from the legacy
 * scheduler to the optimizer as a unit.
 */
@Component
@Slf4j
@ConditionalOnProperty(
    name = "analyzer.snapshot-expiration.enabled",
    havingValue = "true",
    matchIfMissing = false)
public class SnapshotExpirationAnalyzer implements OperationAnalyzer {

  /** The longest the deadline may be configured. */
  static final Duration MAX_DEADLINE = Duration.ofHours(72);

  private static final String ALL_DATABASES = "*";

  private final Set<String> ownedDatabases;
  private final Duration warning;
  private final Duration minInterval;
  private final CadencePolicy cadencePolicy;

  @Autowired
  public SnapshotExpirationAnalyzer(
      @Value("${snapshot-expiration.owned-databases:}") String ownedDatabases,
      @Value("${snapshot-expiration.deadline-hours:72}") long deadlineHours,
      @Value("${snapshot-expiration.warning-hours:48}") long warningHours,
      @Value("${snapshot-expiration.min-interval-hours:12}") long minIntervalHours,
      @Value("${snapshot-expiration.failure-retry-minutes:60}") long failureRetryMinutes,
      @Value("${snapshot-expiration.failure-streak-threshold:3}") int failureStreakThreshold,
      @Value("${snapshot-expiration.failure-backoff-max-hours:6}") long failureBackoffMaxHours,
      @Value("${snapshot-expiration.stale-timeout-hours:12}") long staleTimeoutHours)
      throws InvalidSnapshotExpirationConfigException {
    this(
        Arrays.stream(ownedDatabases.split(","))
            .map(String::trim)
            .filter(database -> !database.isEmpty())
            .collect(Collectors.toSet()),
        Duration.ofHours(deadlineHours),
        Duration.ofHours(warningHours),
        Duration.ofHours(minIntervalHours),
        Duration.ofMinutes(failureRetryMinutes),
        failureStreakThreshold,
        Duration.ofHours(failureBackoffMaxHours),
        Duration.ofHours(staleTimeoutHours));
  }

  SnapshotExpirationAnalyzer(
      Set<String> ownedDatabases,
      Duration deadline,
      Duration warning,
      Duration minInterval,
      Duration failureRetry,
      int failureStreakThreshold,
      Duration failureBackoffMax,
      Duration staleTimeout)
      throws InvalidSnapshotExpirationConfigException {
    requireDeadlineReachable(deadline, warning, minInterval, failureBackoffMax, staleTimeout);
    this.ownedDatabases = ownedDatabases;
    this.warning = warning;
    this.minInterval = minInterval;
    // SE is safe to repeat, so a lost attempt is retried after a shorter in-flight timeout than
    // OFD's: a duplicate run costs one job, a missed run leaves removable data reachable.
    this.cadencePolicy =
        new CadencePolicy(
            minInterval, failureRetry, staleTimeout, failureStreakThreshold, failureBackoffMax);
  }

  /**
   * Refuses knobs that cannot meet the deadline even when every job succeeds: the deadline must be
   * at most 72 hours and the warning before it; the minimum interval, a lost attempt and the
   * longest backoff must each fit between the warning and the deadline.
   */
  private static void requireDeadlineReachable(
      Duration deadline,
      Duration warning,
      Duration minInterval,
      Duration failureBackoffMax,
      Duration staleTimeout)
      throws InvalidSnapshotExpirationConfigException {
    Duration afterWarning = deadline.minus(warning);
    if (deadline.compareTo(MAX_DEADLINE) > 0
        || warning.compareTo(deadline) >= 0
        || minInterval.compareTo(afterWarning) >= 0
        || staleTimeout.compareTo(afterWarning) >= 0
        || failureBackoffMax.compareTo(afterWarning) >= 0) {
      throw new InvalidSnapshotExpirationConfigException(
          String.format(
              "Snapshot expiration knobs cannot meet the deadline: deadline=%s (at most %s),"
                  + " warning=%s (before the deadline); min-interval=%s, stale-timeout=%s and"
                  + " failure-backoff-max=%s must each be shorter than the %s between warning and"
                  + " deadline",
              deadline,
              MAX_DEADLINE,
              warning,
              minInterval,
              staleTimeout,
              failureBackoffMax,
              afterWarning));
    }
  }

  @Override
  public OperationTypeDto getOperationType() {
    return OperationTypeDto.SNAPSHOT_EXPIRATION;
  }

  @Override
  public boolean analyzedByFullScan() {
    return false;
  }

  @Override
  public boolean isEnabled(TableDto table) {
    return owns(table.getDatabaseName());
  }

  /** Whether SE for tables in {@code databaseName} runs on the optimizer. */
  public boolean owns(String databaseName) {
    return ownedDatabases.contains(ALL_DATABASES) || ownedDatabases.contains(databaseName);
  }

  @Override
  public boolean isActiveOpTimedOut(TableOperationDto op) {
    return cadencePolicy.isSubmissionTimedOut(op);
  }

  @Override
  public Instant nextEligibleAt(Instant from, boolean succeeded, int attempts) {
    return cadencePolicy.nextEligibleAt(from, succeeded, attempts);
  }

  @Override
  public boolean shouldSchedule(
      TableDto table,
      Optional<TableOperationDto> currentOp,
      Optional<TableOperationsHistoryDto> latestHistory,
      int consecutiveFailures) {
    Instant now = Instant.now();
    Optional<Instant> dueSince =
        Optional.ofNullable(table.getStats())
            .map(TableStatsDto::getSnapshotExpiration)
            .flatMap(assessment -> dueSince(assessment, now));
    if (!dueSince.isPresent() || currentOp.filter(this::inFlight).isPresent()) {
      return false;
    }
    Optional<TableOperationsHistoryDto> lastSuccess =
        latestHistory.filter(history -> history.getStatus() == HistoryStatusDto.SUCCESS);
    // The current operation's own run succeeded although the work now due was already due when it
    // was submitted.
    boolean leftDueWork =
        currentOp
            .filter(
                op -> lastSuccess.filter(history -> history.getId().equals(op.getId())).isPresent())
            .map(TableOperationDto::getScheduledAt)
            .filter(submittedAt -> dueSince.get().isBefore(submittedAt))
            .isPresent();
    if (leftDueWork) {
      log.warn(
          "Snapshot expiration for {}.{} (uuid={}) succeeded but left work due since {}; needs a"
              + " human",
          table.getDatabaseName(),
          table.getTableId(),
          table.getTableUuid(),
          dueSince.get());
    }
    boolean succeededWithinMinInterval =
        lastSuccess
            .filter(history -> now.isBefore(history.getCompletedAt().plus(minInterval)))
            .isPresent();
    if (succeededWithinMinInterval) {
      return false;
    }
    if (!now.isBefore(dueSince.get().plus(warning))) {
      log.warn(
          "Snapshot expiration for {}.{} (uuid={}) has been due since {}; at risk, needs a human",
          table.getDatabaseName(),
          table.getTableId(),
          table.getTableUuid(),
          dueSince.get());
      return true;
    }
    return cadencePolicy.shouldSchedule(currentOp, latestHistory, consecutiveFailures);
  }

  /** When the table's removable work began: removable at assessment, or a due time now passed. */
  static Optional<Instant> dueSince(SnapshotExpirationDto assessment, Instant now) {
    return Optional.ofNullable(assessment.getExpirableSince())
        .or(
            () ->
                Optional.ofNullable(assessment.getNextDueAt())
                    .filter(nextDueAt -> !nextDueAt.isAfter(now)));
  }

  /** A queued attempt, or a submitted one with no outcome that has not yet timed out. */
  private boolean inFlight(TableOperationDto op) {
    switch (op.getStatus()) {
      case PENDING:
        return true;
      case SCHEDULING:
      case SCHEDULED:
        return op.getNextEligibleAt() == null && !cadencePolicy.isSubmissionTimedOut(op);
      default:
        return false;
    }
  }
}
