package com.linkedin.openhouse.optimizer.analyzer;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

class AnalyzerAuditConfigTest {

  @Test
  void registersLoggingAuditor_whenDeploymentSuppliesNone() {
    new ApplicationContextRunner()
        .withConfiguration(AutoConfigurations.of(AnalyzerAuditConfig.class))
        .run(
            context -> {
              assertThat(context).hasSingleBean(AnalyzerDecisionAuditor.class);
              assertThat(context.getBean(AnalyzerDecisionAuditor.class))
                  .isInstanceOf(LoggingAnalyzerDecisionAuditor.class);
            });
  }

  @Test
  void usesDeploymentAuditor_whenRegisteredThroughBeanMethod() {
    new ApplicationContextRunner()
        .withConfiguration(AutoConfigurations.of(AnalyzerAuditConfig.class))
        .withUserConfiguration(DeploymentAuditorConfig.class)
        .run(
            context -> {
              assertThat(context).hasSingleBean(AnalyzerDecisionAuditor.class);
              assertThat(context.getBean(AnalyzerDecisionAuditor.class))
                  .isSameAs(context.getBean("deploymentAuditor"));
            });
  }

  @Configuration
  static class DeploymentAuditorConfig {
    @Bean
    AnalyzerDecisionAuditor deploymentAuditor() {
      return event -> {};
    }
  }
}
