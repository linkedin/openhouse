package com.linkedin.openhouse.optimizer.batchjobs.batch;

import java.util.stream.Collectors;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Imported by every batch job app: runs its enabled {@link BatchJob} beans at startup, in
 * {@code @Order}.
 */
@Configuration
public class BatchJobConfiguration {

  @Bean
  public BatchJobRunner batchJobRunner(ObjectProvider<BatchJob> jobs) {
    return new BatchJobRunner(jobs.orderedStream().collect(Collectors.toList()));
  }
}
