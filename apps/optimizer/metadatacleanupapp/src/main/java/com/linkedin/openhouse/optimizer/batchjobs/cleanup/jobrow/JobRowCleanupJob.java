package com.linkedin.openhouse.optimizer.batchjobs.cleanup.jobrow;

import com.linkedin.openhouse.optimizer.batchjobs.batch.BatchJob;
import com.linkedin.openhouse.optimizer.batchjobs.batch.BatchResult;
import com.linkedin.openhouse.optimizer.batchjobs.batch.KeysetBatchLoop;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import lombok.extern.slf4j.Slf4j;

/**
 * Purges expired rows of the HouseTables {@code job_row} table, which otherwise grows forever
 * because HouseTables service doesn't support deleting jobs.
 *
 * <p>A row is expired if it was created more than {@code retentionDays} ago, whatever its state.
 * Rows with no creation time are kept. {@link KeysetBatchLoop} walks {@code job_id} and deletes
 * each batch; the DELETE checks the age again. In dry run, the default, it only counts the rows it
 * would delete.
 */
@Slf4j
public class JobRowCleanupJob implements BatchJob {

  private final JobRowCleanupProperties properties;
  private final JobRowCleanupRepository repository;
  private final Clock clock;
  private final KeysetBatchLoop loop;

  public JobRowCleanupJob(
      JobRowCleanupProperties properties,
      JobRowCleanupRepository repository,
      Clock clock,
      KeysetBatchLoop.Sleeper sleeper) {
    this.properties = properties;
    this.repository = repository;
    this.clock = clock;
    this.loop = new KeysetBatchLoop(properties, clock, sleeper);
  }

  @Override
  public String name() {
    return "job_row cleanup";
  }

  @Override
  public BatchResult run() throws InterruptedException {
    properties.validate();
    long cutoffMs =
        clock.instant().minus(Duration.ofDays(properties.getRetentionDays())).toEpochMilli();
    log.info(
        "Purging job_row rows created before {} (dryRun={})",
        Instant.ofEpochMilli(cutoffMs),
        properties.isDryRun());
    return loop.run(
        name(),
        "",
        new KeysetBatchLoop.Step<String>() {
          @Override
          public List<String> nextKeys(String after, int limit) {
            return repository.findExpiredJobIds(after, cutoffMs, limit);
          }

          @Override
          public int process(List<String> jobIds) {
            return repository.deleteExpiredJobs(jobIds, cutoffMs);
          }
        });
  }
}
