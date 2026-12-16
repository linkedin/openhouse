package com.linkedin.openhouse.optimizer.batchjobs.batch;

import java.util.stream.Collectors;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.context.annotation.Bean;

/**
 * Auto-configuration of every batch job app: runs its enabled {@link BatchJob} beans at startup, in
 * {@code @Order}.
 */
@AutoConfiguration
public class BatchJobConfiguration {

  @Bean
  @ConditionalOnMissingBean
  public BatchJobRunner batchJobRunner(ObjectProvider<BatchJob> jobs) {
    return new BatchJobRunner(jobs.orderedStream().collect(Collectors.toList()));
  }
}
