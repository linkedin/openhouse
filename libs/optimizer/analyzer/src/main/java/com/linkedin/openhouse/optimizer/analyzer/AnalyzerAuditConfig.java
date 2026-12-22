package com.linkedin.openhouse.optimizer.analyzer;

import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/** Registers the default {@link AnalyzerDecisionAuditor} when a deployment supplies none. */
@Configuration
public class AnalyzerAuditConfig {

  @Bean
  @ConditionalOnMissingBean(AnalyzerDecisionAuditor.class)
  public AnalyzerDecisionAuditor analyzerDecisionAuditor() {
    return new LoggingAnalyzerDecisionAuditor();
  }
}
