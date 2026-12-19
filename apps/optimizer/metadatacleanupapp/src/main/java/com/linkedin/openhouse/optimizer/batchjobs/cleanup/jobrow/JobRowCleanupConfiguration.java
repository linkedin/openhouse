package com.linkedin.openhouse.optimizer.batchjobs.cleanup.jobrow;

import java.time.Clock;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;

/** Adds the job_row cleanup when {@code metadata-cleanup.job-row.enabled} is true. */
@Configuration
@ConditionalOnProperty(
    prefix = JobRowCleanupProperties.PREFIX,
    name = "enabled",
    havingValue = "true")
@EnableConfigurationProperties(JobRowCleanupProperties.class)
public class JobRowCleanupConfiguration {

  @Bean
  JobRowCleanupJob jobRowCleanupJob(
      JobRowCleanupProperties properties, NamedParameterJdbcTemplate jdbc) {
    return new JobRowCleanupJob(
        properties, new JdbcJobRowCleanupRepository(jdbc), Clock.systemUTC(), Thread::sleep);
  }
}
