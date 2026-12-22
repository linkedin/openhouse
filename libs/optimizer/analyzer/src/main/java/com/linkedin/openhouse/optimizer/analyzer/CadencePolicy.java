package com.linkedin.openhouse.optimizer.analyzer;

import com.linkedin.openhouse.optimizer.model.HistoryStatusDto;
import com.linkedin.openhouse.optimizer.model.TableOperationDto;
import com.linkedin.openhouse.optimizer.model.TableOperationsHistoryDto;
import java.time.Duration;
import java.time.Instant;
import java.util.Optional;

/**
 * Time-based scheduling policy. An analyzer delegates to {@link CadencePolicy} to decide whether to
 * re-issue a recommendation for a table.
 *
 * <p>Two independent guards:
 *
 * <ol>
 *   <li><b>Active-op guard.</b> The analyzer stays out of any table that already has a <i>live</i>
 *       operation — those belong to the scheduler. A {@code CANCELED} row never blocks. A {@code
 *       PENDING} row (not yet claimed) always blocks. A {@code SCHEDULING}/{@code SCHEDULED} row
 *       blocks only until its <b>deadline</b>: once a submitted job fails to reach a terminal
 *       SUCCESS/FAILED within {@code activeOpStaleTimeout} — it died, hung, or its completion
 *       callback was missed — the row is treated as dead and no longer blocks, so the table is
 *       rescheduled rather than wedged forever. The timeout length encodes the bias: short for
 *       cheap/idempotent work (prefer an extra job), long for expensive/mutating work (prefer a
 *       missed job over a duplicate).
 *   <li><b>Cadence guard.</b> With no live op, the decision is based on the most recent completed
 *       history entry: re-evaluate after {@code successRetryInterval} on success, or after {@code
 *       failureRetryInterval} on failure (shorter, for quick recovery).
 *   <li><b>Per-table retry backoff.</b> Once a table accrues {@code failureStreakThreshold}
 *       consecutive FAILED runs, the failure interval grows exponentially per additional failure
 *       (capped at {@code failureBackoffMax}) so a chronically-failing table stops burning jobs. A
 *       single SUCCESS resets the streak, restoring the flat interval — automatic recovery.
 * </ol>
 *
 * <p>The deadline here is derived from the op's {@code scheduledAt} plus {@code
 * activeOpStaleTimeout}. A future enhancement can store an explicit per-operation deadline at
 * schedule time to support per-table overrides (e.g. a larger table gets a longer deadline); this
 * policy already treats the stale timeout as that default deadline.
 *
 * <p>TODO (heartbeats): the fixed {@code activeOpStaleTimeout} cannot distinguish a dead job from a
 * healthy long-running one, so a legitimately slow job that crosses the deadline is rescheduled
 * while still making progress (a "zombie"). A heartbeat from the running job would push its
 * deadline forward so healthy long jobs keep ownership — gated on an {@code attempt_generation}
 * match so a superseded zombie cannot renew and clobber its replacement. Out of scope here; see the
 * PR #812 review discussion.
 */
public class CadencePolicy {

  /** Decision reason: the table has no completed run of this operation. */
  public static final String NEVER_RUN = "NEVER_RUN";

  /** Decision reason: the most recent completed run failed. */
  public static final String LAST_RUN_FAILED = "LAST_RUN_FAILED";

  /** Decision reason: the most recent run succeeded longer ago than the success interval. */
  public static final String SUCCESS_INTERVAL_ELAPSED = "SUCCESS_INTERVAL_ELAPSED";

  /** Decision reason: the most recent run succeeded within the success interval. */
  public static final String WITHIN_SUCCESS_INTERVAL = "WITHIN_SUCCESS_INTERVAL";

  /** Default active-op stale timeout when a caller does not configure one. */
  static final Duration DEFAULT_ACTIVE_OP_STALE_TIMEOUT = Duration.ofHours(3);

  /** Default consecutive-failure count at which exponential backoff engages. */
  static final int DEFAULT_FAILURE_STREAK_THRESHOLD = 3;

  /** Default ceiling on the backed-off failure retry interval. */
  static final Duration DEFAULT_FAILURE_BACKOFF_MAX = Duration.ofHours(24);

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
   * How long a {@code SCHEDULING}/{@code SCHEDULED} operation may sit without reaching a terminal
   * history entry before it is considered dead (missed/hung job) and stops blocking reschedule.
   * Measured from the op's {@code scheduledAt}; an op without one cannot be proven stale.
   */
  private final Duration activeOpStaleTimeout;

  /**
   * Consecutive-FAILED-history count at which the per-table retry backoff engages exponential
   * backoff. Below this, a failed run retries at the flat {@link #failureRetryInterval} (transient
   * failures recover fast); at or above it, the retry interval doubles per additional failure.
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

  /**
   * Judges whether an opted-in table needs the operation from its most recent completed run:
   *
   * <ol>
   *   <li>no completed run: {@link AnalyzerVerdict#YES}, {@link #NEVER_RUN}
   *   <li>the last run failed: {@link AnalyzerVerdict#YES}, {@link #LAST_RUN_FAILED}
   *   <li>the last run succeeded more than {@code successRetryInterval} ago: {@link
   *       AnalyzerVerdict#YES}, {@link #SUCCESS_INTERVAL_ELAPSED}
   *   <li>the last run succeeded within {@code successRetryInterval}: {@link AnalyzerVerdict#NO},
   *       {@link #WITHIN_SUCCESS_INTERVAL}
   * </ol>
   *
   * <p>The failure retry interval and backoff decide when a failed table is retried; {@link
   * #shouldSchedule} applies them after a YES.
   */
  public AnalyzerDecision decide(Optional<TableOperationsHistoryDto> latestHistory) {
    return latestHistory
        .map(this::decideFromLastRun)
        .orElseGet(
            () ->
                AnalyzerDecision.builder().verdict(AnalyzerVerdict.YES).reason(NEVER_RUN).build());
  }

  private AnalyzerDecision decideFromLastRun(TableOperationsHistoryDto lastRun) {
    if (lastRun.getStatus() != HistoryStatusDto.SUCCESS) {
      return AnalyzerDecision.builder()
          .verdict(AnalyzerVerdict.YES)
          .reason(LAST_RUN_FAILED)
          .detail("lastRunId", lastRun.getId())
          .detail("lastRunCompletedAt", lastRun.getCompletedAt().toString())
          .build();
    }
    boolean elapsed =
        Duration.between(lastRun.getCompletedAt(), Instant.now()).compareTo(successRetryInterval)
            > 0;
    return AnalyzerDecision.builder()
        .verdict(elapsed ? AnalyzerVerdict.YES : AnalyzerVerdict.NO)
        .reason(elapsed ? SUCCESS_INTERVAL_ELAPSED : WITHIN_SUCCESS_INTERVAL)
        .detail("lastRunId", lastRun.getId())
        .detail("lastRunCompletedAt", lastRun.getCompletedAt().toString())
        .detail("successInterval", successRetryInterval.toString())
        .build();
  }

  /** Whether a table's consecutive-failure streak has tripped the per-table retry backoff. */
  public boolean isRetryBackoffEngaged(int consecutiveFailures) {
    return consecutiveFailures >= failureStreakThreshold;
  }

  /**
   * Returns {@code true} if a new or refreshed operation record should be upserted.
   *
   * @param currentOp the existing active operation record, or empty if none exists
   * @param latestHistory the most recent history entry for this (table, type), or empty
   * @param consecutiveFailures number of consecutive FAILED history entries ending at {@code
   *     latestHistory}; {@code 0} when the latest run did not fail. Drives exponential backoff once
   *     it reaches {@link #failureStreakThreshold}.
   */
  public boolean shouldSchedule(
      Optional<TableOperationDto> currentOp,
      Optional<TableOperationsHistoryDto> latestHistory,
      int consecutiveFailures) {
    if (currentOp.isPresent()) {
      Instant nextEligibleAt = currentOp.get().getNextEligibleAt();
      if (nextEligibleAt != null) {
        // A terminal outcome (reported success/failure, or expiry) recorded the next retry time; it
        // is the authoritative gate. Block until it elapses, then schedule — so a reported failure
        // retries after its backoff rather than waiting out the stale-timeout, and a dead job backs
        // off instead of rescheduling immediately.
        return !Instant.now().isBefore(nextEligibleAt);
      }
      if (isBlockingActiveOp(currentOp.get()).orElse(true)) {
        return false;
      }
    }
    return latestHistory
        .map(entry -> readyAfterHistoryEntry(entry, consecutiveFailures))
        .orElse(true);
  }

  /**
   * Earliest time to retry after an outcome observed at {@code from}: the success cadence on
   * success, otherwise the failure backoff for {@code attempts}. This is what callers persist to
   * {@code next_eligible_at} on completion or expiry.
   */
  public Instant nextEligibleAt(Instant from, boolean succeeded, int attempts) {
    return from.plus(succeeded ? successRetryInterval : failureInterval(attempts));
  }

  /**
   * Whether an existing operation row should keep the analyzer from issuing a new recommendation,
   * or {@link Optional#empty()} when the row's status is not one this policy classifies. CANCELED
   * never blocks; PENDING always blocks (waiting for the scheduler to claim it); a
   * SCHEDULING/SCHEDULED row blocks only until it passes {@link #activeOpStaleTimeout}, after which
   * it is treated as a dead job eligible for rescheduling. The caller decides how to treat an
   * unclassified status; {@link #shouldSchedule} conservatively treats it as blocking so we never
   * schedule over an op we cannot reason about.
   */
  private Optional<Boolean> isBlockingActiveOp(TableOperationDto op) {
    switch (op.getStatus()) {
      case CANCELED:
        return Optional.of(false);
      case PENDING:
        return Optional.of(true);
      case SCHEDULING:
      case SCHEDULED:
        return Optional.of(!isSubmissionTimedOut(op));
      default:
        return Optional.empty();
    }
  }

  /**
   * Whether a submitted op has exceeded the stale-timeout with no success — i.e. it looks dead.
   * Measured from the submission time ({@code scheduledAt}); an op without one cannot be proven
   * stale, so it is treated as live. This is both the rescheduling trigger and the "logical
   * timeout" the per-table retry backoff counts as a non-success — keeping the two in lockstep.
   *
   * <p>TODO (heartbeats): a fixed deadline flags healthy long-running jobs as dead; see the
   * class-level note on heartbeat-based ownership renewal.
   */
  public boolean isSubmissionTimedOut(TableOperationDto op) {
    // Stale-timeout is measured from when the job was submitted (scheduledAt). Without a submission
    // time we cannot prove the job is stale, so conservatively treat it as live and never
    // reschedule a job we can't prove is dead.
    Instant submittedAt = op.getScheduledAt();
    if (submittedAt == null) {
      return false;
    }
    return Duration.between(submittedAt, Instant.now()).compareTo(activeOpStaleTimeout) > 0;
  }

  private boolean readyAfterHistoryEntry(TableOperationsHistoryDto entry, int consecutiveFailures) {
    Duration interval =
        entry.getStatus() == HistoryStatusDto.SUCCESS
            ? successRetryInterval
            : failureInterval(consecutiveFailures);
    return Duration.between(entry.getCompletedAt(), Instant.now()).compareTo(interval) > 0;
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
