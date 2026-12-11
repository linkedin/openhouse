package com.linkedin.openhouse.optimizer.batchjobs.cleanup;

import com.linkedin.openhouse.optimizer.batchjobs.batch.BatchJobApplication;
import com.linkedin.openhouse.optimizer.batchjobs.batch.BatchJobConfiguration;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.autoconfigure.data.jpa.JpaRepositoriesAutoConfiguration;
import org.springframework.boot.autoconfigure.orm.jpa.HibernateJpaAutoConfiguration;
import org.springframework.context.annotation.Import;

/**
 * Run-once Spring Boot app that cleans up the OpenHouse metadata tables. Each cleanup is a {@link
 * com.linkedin.openhouse.optimizer.batchjobs.batch.BatchJob} in its own subpackage, enabled by its
 * {@code metadata-cleanup.<cleanup>.enabled} property, e.g. {@code
 * metadata-cleanup.job-row.enabled} for {@link
 * com.linkedin.openhouse.optimizer.batchjobs.cleanup.jobrow.JobRowCleanupJob}. Each run executes
 * every enabled cleanup and exits with 0 if all succeeded, 1 otherwise.
 *
 * <p>Runs as the metadata-cleanup k8s CronJob. Spring Boot builds the HouseTables MySQL data source
 * from {@code spring.datasource.*}, e.g. in the CronJob's mounted config file. The cleanups use
 * plain JDBC, so JPA, which the OpenHouse Spring Boot conventions put on the classpath, is
 * excluded: the app connects to the database only when a cleanup runs.
 */
@SpringBootApplication(
    exclude = {HibernateJpaAutoConfiguration.class, JpaRepositoriesAutoConfiguration.class})
@Import(BatchJobConfiguration.class)
public class MetadataCleanupApplication {

  public static final String PREFIX = "metadata-cleanup";

  protected MetadataCleanupApplication() {}

  public static void main(String[] args) {
    BatchJobApplication.run(MetadataCleanupApplication.class, PREFIX, args);
  }
}
