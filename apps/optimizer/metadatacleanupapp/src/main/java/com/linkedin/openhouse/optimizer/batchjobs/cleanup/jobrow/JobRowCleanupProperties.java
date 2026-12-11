package com.linkedin.openhouse.optimizer.batchjobs.cleanup.jobrow;

import com.linkedin.openhouse.optimizer.batchjobs.batch.BatchJobProperties;
import lombok.Data;
import lombok.EqualsAndHashCode;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Settings of the job_row cleanup, bound from {@code metadata-cleanup.job-row.*}, e.g. the
 * environment variable {@code METADATA_CLEANUP_JOB_ROW_DRY_RUN}. The batch settings come from
 * {@link BatchJobProperties}; the job runs in dry run unless {@code dryRun} is false.
 */
@Data
@EqualsAndHashCode(callSuper = true)
@ConfigurationProperties(prefix = JobRowCleanupProperties.PREFIX)
public class JobRowCleanupProperties extends BatchJobProperties {

  public static final String PREFIX = "metadata-cleanup.job-row";

  /**
   * Whether the metadata-cleanup app runs this cleanup; read by {@link JobRowCleanupConfiguration}.
   */
  private boolean enabled;

  /** Rows created more than this many days ago are deleted, whatever their state. */
  private int retentionDays = 30;

  @Override
  public void validate() {
    super.validate();
    check(retentionDays >= 1, "retentionDays must be >= 1");
  }
}
