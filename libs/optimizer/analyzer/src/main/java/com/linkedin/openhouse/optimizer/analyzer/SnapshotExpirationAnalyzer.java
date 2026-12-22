package com.linkedin.openhouse.optimizer.analyzer;

import com.linkedin.openhouse.optimizer.model.HistoryStatusDto;
import com.linkedin.openhouse.optimizer.model.OperationTypeDto;
import com.linkedin.openhouse.optimizer.model.TableDto;
import com.linkedin.openhouse.optimizer.model.TableOperationDto;
import com.linkedin.openhouse.optimizer.model.TableOperationsHistoryDto;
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
 * <p>The analyzer schedules SE for a table whose snapshots, branches and tags, read from its stats,
 * show deleted data still reachable through a snapshot the SE job would remove now. It assesses the
 * table each time it evaluates it: after each commit, and in every full scan, which catches work
 * that becomes removable without a commit.
 *
 * <p>SE waits at least {@code min-interval-hours} (12) after a table's last successful run. Once
 * due, a table has a deadline: everything removable must be removed within {@code
 * snapshot-expiration.deadline-hours} (at most 72) of becoming removable. After failures SE backs
 * off, but once the work has been due for {@code warning-hours} the backoff gives way: the table is
 * scheduled as soon as no attempt is in flight and the minimum interval allows. From then on, every
 * evaluation logs the table as at risk for a human to look at, whether or not it schedules SE.
 *
 * <p>When a successful run leaves work that was already due when it was submitted, the table still
 * waits the minimum interval, and each evaluation logs it for a human to look at.
 *
 * <p>SE runs only on primary tables in databases listed in {@code snapshot-expiration.databases}
 * ({@code *} for all), the rollout scope. The optimizer runs SE beside the legacy daily job, and
 * repeating SE is safe.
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

  private final Set<String> databases;
  private final Duration warning;
  private final Duration minInterval;
  private final CadencePolicy cadencePolicy;

  @Autowired
  public SnapshotExpirationAnalyzer(
      @Value("${snapshot-expiration.databases:}") String databases,
      @Value("${snapshot-expiration.deadline-hours:72}") long deadlineHours,
      @Value("${snapshot-expiration.warning-hours:48}") long warningHours,
      @Value("${snapshot-expiration.min-interval-hours:12}") long minIntervalHours,
      @Value("${snapshot-expiration.failure-retry-minutes:60}") long failureRetryMinutes,
      @Value("${snapshot-expiration.failure-streak-threshold:3}") int failureStreakThreshold,
      @Value("${snapshot-expiration.failure-backoff-max-hours:6}") long failureBackoffMaxHours,
      @Value("${snapshot-expiration.stale-timeout-hours:12}") long staleTimeoutHours)
      throws InvalidSnapshotExpirationConfigException {
    this(
        Arrays.stream(databases.split(","))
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
      Set<String> databases,
      Duration deadline,
      Duration warning,
      Duration minInterval,
      Duration failureRetry,
      int failureStreakThreshold,
      Duration failureBackoffMax,
      Duration staleTimeout)
      throws InvalidSnapshotExpirationConfigException {
    requireDeadlineReachable(deadline, warning, minInterval, failureBackoffMax, staleTimeout);
    this.databases = databases;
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
  public boolean isEnabled(TableDto table) {
    return databases.contains(ALL_DATABASES) || databases.contains(table.getDatabaseName());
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
    Optional<SnapshotExpirationAssessment> assessment =
        Optional.ofNullable(table.getStats())
            .map(stats -> SnapshotExpirationAssessment.assess(stats, now));
    Optional<Instant> expirableSince =
        assessment.flatMap(SnapshotExpirationAssessment::getExpirableSince);
    if (expirableSince.isEmpty()) {
      log.debug(
          "Snapshot expiration for {}.{} (uuid={}) not due; next due at {}",
          table.getDatabaseName(),
          table.getTableId(),
          table.getTableUuid(),
          assessment.flatMap(SnapshotExpirationAssessment::getNextDueAt));
      return false;
    }
    Instant dueSince = expirableSince.get();
    boolean atRisk = !now.isBefore(dueSince.plus(warning));
    if (atRisk) {
      log.warn(
          "Snapshot expiration for {}.{} (uuid={}) has been due since {}; at risk, needs a human",
          table.getDatabaseName(),
          table.getTableId(),
          table.getTableUuid(),
          dueSince);
    }
    if (currentOp.filter(this::inFlight).isPresent()) {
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
            .filter(dueSince::isBefore)
            .isPresent();
    if (leftDueWork) {
      log.warn(
          "Snapshot expiration for {}.{} (uuid={}) succeeded but left work due since {}; needs a"
              + " human",
          table.getDatabaseName(),
          table.getTableId(),
          table.getTableUuid(),
          dueSince);
    }
    boolean succeededWithinMinInterval =
        lastSuccess
            .filter(history -> now.isBefore(history.getCompletedAt().plus(minInterval)))
            .isPresent();
    if (succeededWithinMinInterval) {
      return false;
    }
    if (atRisk) {
      return true;
    }
    return cadencePolicy.shouldSchedule(currentOp, latestHistory, consecutiveFailures);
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
