package com.linkedin.openhouse.optimizer.batchjobs.batch;

import java.time.Duration;
import java.time.temporal.ChronoUnit;
import javax.validation.constraints.Max;
import javax.validation.constraints.Min;
import javax.validation.constraints.NotNull;
import lombok.Data;
import org.hibernate.validator.constraints.time.DurationMin;
import org.springframework.boot.convert.DurationUnit;
import org.springframework.validation.annotation.Validated;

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
 * Unset settings keep the defaults below. Out-of-range settings fail the app at startup.
 */
@Data
@Validated
public class BatchJobProperties {

  /** When true, only counts the rows that would be processed. */
  private boolean dryRun = true;

  /** Rows per batch; each batch is one short transaction. */
  @Min(1)
  @Max(10_000)
  private int batchSize = 1000;

  /** Rows per run; the next run continues where this one stopped. */
  @Min(1)
  private long maxRowsPerRun = 1_000_000L;

  /** Pause between batches, e.g. {@code 100ms}; a bare number is in milliseconds. */
  @NotNull
  @DurationMin(millis = 0)
  private Duration sleepBetweenBatches = Duration.ofMillis(100);

  /** Longest a run may take, e.g. {@code 45m}; a bare number is in minutes. */
  @NotNull
  @DurationMin(minutes = 1)
  @DurationUnit(ChronoUnit.MINUTES)
  private Duration maxRuntime = Duration.ofMinutes(45);
}
