package com.linkedin.openhouse.optimizer.analyzer;

import com.linkedin.openhouse.optimizer.model.HistoryStatusDto;
import com.linkedin.openhouse.optimizer.model.OperationStatusDto;
import com.linkedin.openhouse.optimizer.model.TableOperationDto;
import java.time.Duration;
import java.time.Instant;
import java.util.Optional;
import lombok.extern.slf4j.Slf4j;

/**
 * Time-based scheduling policy. An analyzer delegates to {@link CadencePolicy} to decide whether to
 * re-issue a recommendation for a table.
 *
 * <p>The worker callback records the retry time on completion. When a job never reports, the
 * analyzer records a failure backoff on expiry instead. Only the latest attempt gates new work.
 */
@Slf4j
public class CadencePolicy {

  /** Default active-op stale timeout when a caller does not configure one. */
  static final Duration DEFAULT_ACTIVE_OP_STALE_TIMEOUT = Duration.ofHours(3);

  /** Default consecutive-failure count at which exponential backoff engages. */
  static final int DEFAULT_FAILURE_STREAK_THRESHOLD = 3;

  /** Default ceiling on the backed-off failure retry interval. */
  static final Duration DEFAULT_FAILURE_BACKOFF_MAX = Duration.ofHours(24);

  /**
   * How long a {@code SCHEDULED} operation may wait for its job id. The scheduler writes the job id
   * when the Jobs Service accepts the job request, and the request times out after 30 seconds. An
   * operation with no job id after this deadline had a failed job request, or its scheduler stopped
   * before it wrote the job id. The analyzer then treats it as a dead job.
   */
  static final Duration LAUNCH_DEADLINE = Duration.ofMinutes(5);

  /**
   * How long to wait after a successful operation before re-evaluating the table. For example, if
   * set to 16 hours and OFD succeeded at 10:00 AM Monday, the table becomes eligible again at 2:00
   * AM Tuesday. Configured below 24h so that at least one re-evaluation is guaranteed within any
   * rolling 24-hour window regardless of when the prior run landed.
   */
  private final Duration successRetryInterval;

  /**
   * How long to wait after a failed operation before retrying. Shorter than the success interval to
   * allow quick recovery. For example, if set to 1 hour and OFD failed at 2:00 PM, the table
   * becomes eligible for retry at 3:00 PM.
   */
  private final Duration failureRetryInterval;

  /**
   * How long a {@code SCHEDULED} operation with a job id may sit without reaching a terminal
   * outcome before it is considered dead (missed/hung job) and stops blocking reschedule. Measured
   * from the op's {@code scheduledAt}; an op without one cannot be proven stale.
   */
  private final Duration activeOpStaleTimeout;

  /**
   * Consecutive failure count at which the per-table retry backoff engages exponential backoff.
   * Below this, a failed run retries at the flat {@link #failureRetryInterval} (transient failures
   * recover fast); at or above it, the retry interval doubles per additional failure.
   */
  private final int failureStreakThreshold;

  /** Ceiling on the backed-off failure retry interval, so backoff cannot grow without bound. */
  private final Duration failureBackoffMax;

  public CadencePolicy(
      Duration successRetryInterval,
      Duration failureRetryInterval,
      Duration activeOpStaleTimeout,
      int failureStreakThreshold,
      Duration failureBackoffMax) {
    this.successRetryInterval = successRetryInterval;
    this.failureRetryInterval = failureRetryInterval;
    this.activeOpStaleTimeout = activeOpStaleTimeout;
    this.failureStreakThreshold = failureStreakThreshold;
    this.failureBackoffMax = failureBackoffMax;
  }

  /**
   * Uses {@link #DEFAULT_FAILURE_STREAK_THRESHOLD} and {@link #DEFAULT_FAILURE_BACKOFF_MAX} for the
   * per-table retry backoff.
   */
  public CadencePolicy(
      Duration successRetryInterval, Duration failureRetryInterval, Duration activeOpStaleTimeout) {
    this(
        successRetryInterval,
        failureRetryInterval,
        activeOpStaleTimeout,
        DEFAULT_FAILURE_STREAK_THRESHOLD,
        DEFAULT_FAILURE_BACKOFF_MAX);
  }

  /** Uses {@link #DEFAULT_ACTIVE_OP_STALE_TIMEOUT} for the active-op deadline. */
  public CadencePolicy(Duration successRetryInterval, Duration failureRetryInterval) {
    this(successRetryInterval, failureRetryInterval, DEFAULT_ACTIVE_OP_STALE_TIMEOUT);
  }

  /** The runner records expiry before consulting this gate. An unsettled claim always blocks. */
  public boolean shouldSchedule(Optional<TableOperationDto> currentOp) {
    if (currentOp.isEmpty()) {
      return true;
    }
    TableOperationDto op = currentOp.get();
    Instant retryAt = op.getNextEligibleAt();
    boolean succeeded = op.getOutcome() == HistoryStatusDto.SUCCESS;
    if (retryAt == null) {
      if (op.getOutcome() == null) {
        return op.getStatus() == OperationStatusDto.CANCELED;
      }
      // A callback received while this analyzer was disabled could not compute its cadence.
      retryAt = nextEligibleAt(op.getCompletedAt(), succeeded, op.getAttempts());
    }
    if (!succeeded && op.getAttempts() >= failureStreakThreshold) {
      log.warn(
          "{} retry backoff engaged for {}.{} (uuid={}): {} consecutive failures",
          op.getOperationType(),
          op.getDatabaseName(),
          op.getTableName(),
          op.getTableUuid(),
          op.getAttempts());
    }
    return !Instant.now().isBefore(retryAt);
  }

  /**
   * Earliest time to retry after an outcome observed at {@code from}: the success cadence on
   * success, otherwise the failure backoff for {@code attempts}. This is what callers persist to
   * {@code next_eligible_at} on completion or expiry.
   */
  public Instant nextEligibleAt(Instant from, boolean succeeded, int attempts) {
    return from.plus(succeeded ? successRetryInterval : failureInterval(attempts));
  }

  /** Only a scheduled submission with neither a worker result nor an expiry can time out. */
  public boolean isSubmissionTimedOut(TableOperationDto op) {
    if (op.getStatus() != OperationStatusDto.SCHEDULED
        || op.getScheduledAt() == null
        || op.getOutcome() != null
        || op.getNextEligibleAt() != null) {
      return false;
    }
    Duration deadline = op.getJobId() == null ? LAUNCH_DEADLINE : activeOpStaleTimeout;
    return Duration.between(op.getScheduledAt(), Instant.now()).compareTo(deadline) > 0;
  }

  /**
   * Flat {@link #failureRetryInterval} until the streak reaches {@link #failureStreakThreshold};
   * from there the interval doubles per additional consecutive failure (exponential backoff),
   * capped at {@link #failureBackoffMax}. A single SUCCESS resets the streak to 0, restoring the
   * flat interval — this is the per-table retry backoff's automatic recovery.
   */
  private Duration failureInterval(int consecutiveFailures) {
    if (consecutiveFailures < failureStreakThreshold) {
      return failureRetryInterval;
    }
    return backoffInterval(failureRetryInterval, consecutiveFailures - 1);
  }

  /**
   * Doubles {@code interval} up to {@code doublings} times, stopping early once it reaches {@link
   * #failureBackoffMax}. Expressed as a fold so there is no mutable accumulator; the streak window
   * and the cap both bound the recursion depth to a handful of frames.
   */
  private Duration backoffInterval(Duration interval, int doublings) {
    if (doublings <= 0 || interval.compareTo(failureBackoffMax) >= 0) {
      return interval.compareTo(failureBackoffMax) > 0 ? failureBackoffMax : interval;
    }
    return backoffInterval(interval.multipliedBy(2), doublings - 1);
  }
}
