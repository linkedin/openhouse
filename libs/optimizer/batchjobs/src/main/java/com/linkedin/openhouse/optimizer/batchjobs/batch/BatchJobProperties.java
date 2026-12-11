package com.linkedin.openhouse.optimizer.batchjobs.batch;

import lombok.Data;

/**
 * Settings shared by every {@link BatchJob}: dry run, batch size and per-run limits. A job's
 * properties class extends this one and binds it under its own prefix with
 * {@code @ConfigurationProperties}. Each setting can then come from:
 *
 * <ul>
 *   <li>the job's CronJob config file, mounted and passed as {@code
 *       --spring.config.additional-location}, e.g. {@code metadata-cleanup.job-row.batch-size:
 *       500};
 *   <li>an environment variable, e.g. {@code METADATA_CLEANUP_JOB_ROW_BATCH_SIZE=500}, which wins
 *       over the config file.
 * </ul>
 *
 * Unset settings keep the defaults below.
 */
@Data
public class BatchJobProperties {

  /** When true, only counts the rows that would be processed. */
  private boolean dryRun = true;

  /** Rows per batch; each batch is one short transaction. */
  private int batchSize = 1000;

  /** Rows per run; the next run continues where this one stopped. */
  private long maxRowsPerRun = 1_000_000L;

  private long sleepBetweenBatchesMs = 100L;

  private long maxRuntimeMinutes = 45L;

  /**
   * Throws {@link IllegalArgumentException} if a setting is out of range. Subclasses add their own
   * checks.
   */
  public void validate() {
    check(batchSize >= 1 && batchSize <= 10_000, "batchSize must be in [1, 10000]");
    check(maxRowsPerRun >= 1, "maxRowsPerRun must be >= 1");
    check(sleepBetweenBatchesMs >= 0, "sleepBetweenBatchesMs must be >= 0");
    check(maxRuntimeMinutes >= 1, "maxRuntimeMinutes must be >= 1");
  }

  protected static void check(boolean condition, String message) {
    if (!condition) {
      throw new IllegalArgumentException(message);
    }
  }
}
