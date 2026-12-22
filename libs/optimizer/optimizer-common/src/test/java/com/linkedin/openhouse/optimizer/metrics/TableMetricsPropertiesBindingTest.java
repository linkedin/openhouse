package com.linkedin.openhouse.optimizer.metrics;

import static org.assertj.core.api.Assertions.assertThat;

import com.linkedin.openhouse.optimizer.db.OperationType;
import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Configuration;

class TableMetricsPropertiesBindingTest {

  private final ApplicationContextRunner contextRunner =
      new ApplicationContextRunner().withUserConfiguration(TestConfig.class);

  @Test
  void bindsOptimizerMetricsPrefixOverrides() {
    TableMetricSpec statsSpec =
        TableMetricSpec.ageBuckets(
            OperationType.TABLE_STATS_COLLECTION,
            TableMetrics.DUE_AT,
            Duration.ofHours(24).toMillis());
    TableMetricSpec ofdSpec =
        TableMetricSpec.ageBuckets(
            OperationType.ORPHAN_FILES_DELETION,
            TableMetrics.DUE_AT,
            Duration.ofHours(72).toMillis());

    contextRunner
        .withPropertyValues(
            "optimizer.metrics.exporter.enabled=false",
            "optimizer.metrics.exporter.interval-ms=60000",
            "optimizer.metrics.thresholds.TABLE_STATS_COLLECTION.due_at.freshness-window-ms=3600000")
        .run(
            ctx -> {
              TableMetricsProperties props = ctx.getBean(TableMetricsProperties.class);
              assertThat(props.getExporter().isEnabled()).isFalse();
              assertThat(props.getExporter().getIntervalMs()).isEqualTo(60000L);
              assertThat(props.resolveFreshnessWindowMs(statsSpec)).isEqualTo(3_600_000L);
              assertThat(props.resolveFreshnessWindowMs(ofdSpec))
                  .isEqualTo(Duration.ofHours(72).toMillis());
              assertThat(props.resolveThreshold(statsSpec)).isEmpty();
            });
  }

  @Configuration
  @EnableConfigurationProperties(TableMetricsProperties.class)
  static class TestConfig {}
}
