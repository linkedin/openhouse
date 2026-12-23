package com.linkedin.openhouse.optimizer.analyzer;

import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.context.annotation.Bean;

/**
 * Registers {@link LoggingAnalyzerDecisionAuditor} when the deployment supplies no auditor. As
 * auto-configuration it runs after the application's own beans, so a replacement registered as a
 * component or through a {@code @Bean} method takes its place.
 */
@AutoConfiguration
public class AnalyzerAuditConfig {

  @Bean
  @ConditionalOnMissingBean(AnalyzerDecisionAuditor.class)
  public AnalyzerDecisionAuditor analyzerDecisionAuditor() {
    return new LoggingAnalyzerDecisionAuditor();
  }
}
