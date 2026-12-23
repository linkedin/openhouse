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
 * <p>The analyzer queues SE for a table that never ran, whose latest attempt failed, that committed
 * since its last successful run, or whose last successful run is at least {@code
 * snapshot-expiration.backstop-hours} (60) old. A commit is read from the table's {@code
 * updatedAt}, which the optimizer service stamps on every published commit. SE waits at least
 * {@code min-interval-hours} (12) after a successful run. A failed or lost attempt is retried under
 * the {@link CadencePolicy} failure backoff and stale timeout. The backstop is shorter than {@code
 * deadline-hours} (at most 72), which leaves time for the queued run to finish before the deadline.
 *
 * <p>When an attempt in flight or the failure backoff holds a table that is due, each evaluation
 * logs the table for a human if its last successful run is at least {@code deadline-hours} old or
 * its failed attempts in a row have engaged the failure backoff.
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
  private final Duration backstop;
  private final Duration deadline;
  private final CadencePolicy cadencePolicy;

  @Autowired
  public SnapshotExpirationAnalyzer(
      @Value("${snapshot-expiration.databases:}") String databases,
      @Value("${snapshot-expiration.backstop-hours:60}") long backstopHours,
      @Value("${snapshot-expiration.deadline-hours:72}") long deadlineHours,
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
        Duration.ofHours(backstopHours),
        Duration.ofHours(deadlineHours),
        Duration.ofHours(minIntervalHours),
        Duration.ofMinutes(failureRetryMinutes),
        failureStreakThreshold,
        Duration.ofHours(failureBackoffMaxHours),
        Duration.ofHours(staleTimeoutHours));
  }

  SnapshotExpirationAnalyzer(
      Set<String> databases,
      Duration backstop,
      Duration deadline,
      Duration minInterval,
      Duration failureRetry,
      int failureStreakThreshold,
      Duration failureBackoffMax,
      Duration staleTimeout)
      throws InvalidSnapshotExpirationConfigException {
    if (deadline.compareTo(MAX_DEADLINE) > 0
        || backstop.compareTo(deadline) >= 0
        || minInterval.compareTo(deadline) >= 0
        || failureBackoffMax.compareTo(deadline) >= 0) {
      throw new InvalidSnapshotExpirationConfigException(
          String.format(
              "Snapshot expiration deadline=%s must be at most %s, and backstop=%s, min-interval=%s"
                  + " and failure-backoff-max=%s must each be shorter than the deadline",
              deadline, MAX_DEADLINE, backstop, minInterval, failureBackoffMax));
    }
    this.databases = databases;
    this.backstop = backstop;
    this.deadline = deadline;
    // The success interval is the minimum interval, so CadencePolicy holds a table for it after a
    // successful run. SE is safe to repeat, so a lost attempt is retried after a shorter in-flight
    // timeout than OFD's: a duplicate run costs one job, a missed run leaves expired snapshots.
    this.cadencePolicy =
        new CadencePolicy(
            minInterval, failureRetry, staleTimeout, failureStreakThreshold, failureBackoffMax);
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
    Optional<Instant> lastSuccessAt =
        latestHistory
            .filter(history -> history.getStatus() == HistoryStatusDto.SUCCESS)
            .map(TableOperationsHistoryDto::getCompletedAt);
    boolean due =
        lastSuccessAt
            .map(
                successAt ->
                    successAt.isBefore(table.getUpdatedAt())
                        || !now.isBefore(successAt.plus(backstop)))
            .orElse(true);
    if (!due) {
      return false;
    }
    boolean ready = cadencePolicy.shouldSchedule(currentOp, latestHistory, consecutiveFailures);
    boolean pastDeadline =
        lastSuccessAt.filter(successAt -> !now.isBefore(successAt.plus(deadline))).isPresent();
    if (!ready && (pastDeadline || cadencePolicy.isRetryBackoffEngaged(consecutiveFailures))) {
      log.warn(
          "Snapshot expiration for {}.{} (uuid={}) needs a human: latest run {}, {} failed"
              + " attempts in a row, {} deadline, held by {}",
          table.getDatabaseName(),
          table.getTableId(),
          table.getTableUuid(),
          latestHistory
              .map(history -> history.getStatus() + " at " + history.getCompletedAt())
              .orElse("none"),
          consecutiveFailures,
          deadline,
          currentOp.filter(cadencePolicy::isInFlight).isPresent()
              ? "an attempt in flight"
              : "the failure backoff");
    }
    return ready;
  }
}
