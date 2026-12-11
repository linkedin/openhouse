package com.linkedin.openhouse.optimizer.batchjobs.batch;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import lombok.extern.slf4j.Slf4j;

/**
 * Walks a table in primary key order, one batch at a time, and stops at the per-run limits of
 * {@link BatchJobProperties}. Each iteration selects the next {@code batchSize} keys after the last
 * key seen, lets the job process them (unless in dry run), and sleeps to limit MySQL load and
 * replication lag. The run stops after {@code maxRowsPerRun} rows, after {@code maxRuntimeMinutes},
 * or when no rows are left.
 *
 * <p>Keyset paging instead of {@code OFFSET} keeps every SELECT on the primary key index, and the
 * job does not need to remember a cursor between runs: rows already processed no longer match.
 */
@Slf4j
public class KeysetBatchLoop {

  /**
   * One job's keyset queries; {@code K} is the primary key, e.g. a job id or a (database, table)
   * pair.
   */
  public interface Step<K> {
    /** Returns up to {@code limit} matching keys after {@code after}, in primary key order. */
    List<K> nextKeys(K after, int limit);

    /**
     * Processes the batch, e.g. deletes or copies its rows, and returns the number of rows changed.
     */
    int process(List<K> keys);
  }

  /** Sleeps between batches; replaceable in tests. */
  public interface Sleeper {
    void sleep(long ms) throws InterruptedException;
  }

  private final BatchJobProperties properties;
  private final Clock clock;
  private final Sleeper sleeper;

  public KeysetBatchLoop(BatchJobProperties properties, Clock clock, Sleeper sleeper) {
    this.properties = properties;
    this.clock = clock;
    this.sleeper = sleeper;
  }

  /**
   * Runs the loop from {@code firstCursor}, a key lower than every real key (e.g. the empty
   * string).
   *
   * @throws IllegalArgumentException if a setting is out of range
   */
  public <K> BatchResult run(String name, K firstCursor, Step<K> step) throws InterruptedException {
    properties.validate();
    Instant start = clock.instant();
    Duration maxRuntime = Duration.ofMinutes(properties.getMaxRuntimeMinutes());
    Instant deadline = start.plus(maxRuntime);

    K cursor = firstCursor;
    long matched = 0;
    long processed = 0;
    int batches = 0;
    boolean completed = false;
    while (true) {
      long remaining = properties.getMaxRowsPerRun() - matched;
      if (remaining <= 0) {
        log.info("{}: reached maxRowsPerRun={}", name, properties.getMaxRowsPerRun());
        break;
      }
      if (!clock.instant().isBefore(deadline)) {
        log.info("{}: reached maxRuntime={}", name, maxRuntime);
        break;
      }
      // At most batchSize, an int.
      int limit = Math.toIntExact(Math.min(properties.getBatchSize(), remaining));
      List<K> keys = step.nextKeys(cursor, limit);
      if (keys.isEmpty()) {
        completed = true;
        break;
      }
      batches++;
      matched += keys.size();
      cursor = keys.get(keys.size() - 1);
      int batchProcessed = properties.isDryRun() ? 0 : step.process(keys);
      processed += batchProcessed;
      log.info(
          "{}: batch {} done, matched={} processed={}", name, batches, keys.size(), batchProcessed);
      if (batches % 100 == 0) {
        log.info(
            "{}: progress batches={} matched={} processed={} cursor={}",
            name,
            batches,
            matched,
            processed,
            cursor);
      }
      if (keys.size() < limit) {
        completed = true;
        break;
      }
      // No sleep once the row limit is reached, and never past the deadline: the next iteration
      // stops the run.
      if (matched < properties.getMaxRowsPerRun() && properties.getSleepBetweenBatchesMs() > 0) {
        long untilDeadlineMs = Duration.between(clock.instant(), deadline).toMillis();
        long sleepMs = Math.min(properties.getSleepBetweenBatchesMs(), untilDeadlineMs);
        if (sleepMs > 0) {
          sleeper.sleep(sleepMs);
        }
      }
    }

    log.info(
        "Finished {} in {}: dryRun={} matched={} processed={} batches={} completed={}",
        name,
        Duration.between(start, clock.instant()),
        properties.isDryRun(),
        matched,
        processed,
        batches,
        completed);
    return new BatchResult(matched, processed, batches, completed);
  }
}
