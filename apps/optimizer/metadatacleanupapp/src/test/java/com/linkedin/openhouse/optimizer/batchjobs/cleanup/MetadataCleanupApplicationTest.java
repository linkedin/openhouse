package com.linkedin.openhouse.optimizer.batchjobs.cleanup;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.linkedin.openhouse.optimizer.batchjobs.batch.BatchJobRunner;
import com.linkedin.openhouse.optimizer.batchjobs.batch.BatchResult;
import com.linkedin.openhouse.optimizer.batchjobs.cleanup.jobrow.JobRowCleanupJob;
import com.linkedin.openhouse.optimizer.batchjobs.cleanup.jobrow.JobRowCleanupProperties;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.context.properties.bind.validation.BindValidationException;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.core.NestedExceptionUtils;
import org.springframework.jdbc.core.JdbcTemplate;

/**
 * Boots {@link MetadataCleanupApplication} against an in-memory H2 database in MySQL mode, with the
 * {@code job_row} table from the test {@code schema.sql}, to check the Spring wiring and the SQL.
 */
public class MetadataCleanupApplicationTest {

  @Test
  public void testDeletesExpiredRowsThroughSpringContext() throws Exception {
    try (ConfigurableApplicationContext context =
        SpringApplication.run(
            MetadataCleanupApplication.class,
            "--spring.main.web-application-type=none",
            "--spring.datasource.url=jdbc:h2:mem:jobrowcleanup;MODE=MySQL;DB_CLOSE_DELAY=-1",
            "--spring.sql.init.mode=always",
            "--metadata-cleanup.job-row.enabled=true",
            "--metadata-cleanup.job-row.batch-size=2",
            "--metadata-cleanup.job-row.sleep-between-batches=0")) {
      // The run at startup is a dry run on an empty table.
      assertEquals(0, context.getBean(BatchJobRunner.class).getExitCode());

      JdbcTemplate jdbc = new JdbcTemplate(context.getBean(DataSource.class));
      long old = Instant.now().minus(Duration.ofDays(31)).toEpochMilli();
      long recent = Instant.now().minus(Duration.ofDays(29)).toEpochMilli();
      Object[][] rows = {
        {"a_1", "SUCCEEDED", old},
        {"a_2", "FAILED", old},
        {"a_3", "RUNNING", old},
        {"a_4", "SUCCEEDED", recent},
        {"a_5", "CANCELLED", old},
        {"a_6", "SKIPPED", null},
        {"a_7", "SKIPPED", old},
        {"a_8", "QUEUED", old}
      };
      for (Object[] row : rows) {
        jdbc.update(
            "INSERT INTO job_row (job_id, state, job_name, cluster_id, creation_time_ms) VALUES (?, ?, 'j', 'c', ?)",
            row);
      }

      JobRowCleanupProperties properties = context.getBean(JobRowCleanupProperties.class);
      JobRowCleanupJob job = context.getBean(JobRowCleanupJob.class);
      BatchResult dryRun = job.run();
      assertEquals(6, dryRun.getMatched());
      assertEquals(8, jdbc.queryForObject("SELECT COUNT(*) FROM job_row", Integer.class));

      properties.setDryRun(false);
      BatchResult result = job.run();
      assertEquals(6, result.getProcessed());
      assertTrue(result.isCompleted());
      List<String> remaining =
          jdbc.queryForList("SELECT job_id FROM job_row ORDER BY job_id", String.class);
      assertEquals(Arrays.asList("a_4", "a_6"), remaining);
    }
  }

  @Test
  public void testJobRowCleanupIsOffUnlessEnabled() {
    try (ConfigurableApplicationContext context =
        SpringApplication.run(
            MetadataCleanupApplication.class,
            "--spring.main.web-application-type=none",
            "--spring.datasource.url=jdbc:h2:mem:metadatacleanupoff;MODE=MySQL;DB_CLOSE_DELAY=-1",
            "--spring.sql.init.mode=always")) {
      assertTrue(context.getBeansOfType(JobRowCleanupJob.class).isEmpty());
      assertEquals(0, context.getBean(BatchJobRunner.class).getExitCode());
    }
  }

  @Test
  public void testZeroRetentionFailsAtStartup() {
    Exception e =
        assertThrows(
            Exception.class,
            () ->
                SpringApplication.run(
                    MetadataCleanupApplication.class,
                    "--spring.main.web-application-type=none",
                    "--spring.datasource.url=jdbc:h2:mem:metadatacleanupbad;MODE=MySQL",
                    "--metadata-cleanup.job-row.enabled=true",
                    "--metadata-cleanup.job-row.retention-days=0"));
    assertInstanceOf(BindValidationException.class, NestedExceptionUtils.getMostSpecificCause(e));
  }
}
