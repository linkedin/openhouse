package com.linkedin.openhouse.optimizer.metrics;

import com.linkedin.openhouse.optimizer.db.OperationType;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Duration;
import java.util.stream.Collectors;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Spring Boot wiring for the external observation / operation-event fan-out pipeline and
 * code-registered metric specs.
 *
 * <p>Current-state persistence to {@code table_metrics} runs inside the optimizer service's
 * database transaction. Deployments add external post-commit sinks (e.g. LinkedIn Kafka) simply by
 * registering {@link TableMetricsSink} or {@link OperationEventSink} beans — no bean-name
 * convention is required, and the composite publishers automatically fan out to every registered
 * sink.
 */
@Configuration
@EnableConfigurationProperties(TableMetricsProperties.class)
public class TableMetricsConfiguration {

  @Bean
  @ConditionalOnMissingBean(TableMetricsPublisher.class)
  public TableMetricsPublisher tableMetricsPublisher(
      ObjectProvider<TableMetricsSink> sinks,
      ObjectProvider<MeterRegistry> meterRegistry,
      @Value("${optimizer.metrics.publisher.sink-timeout-ms:5000}") long sinkTimeoutMs,
      @Value("${optimizer.metrics.publisher.max-threads:4}") int maxThreads,
      @Value("${optimizer.metrics.publisher.queue-capacity-per-thread:256}")
          int queueCapacityPerThread) {
    return new CompositeTableMetricsPublisher(
        sinks.orderedStream().collect(Collectors.toList()),
        meterRegistry.getIfAvailable(),
        Duration.ofMillis(sinkTimeoutMs),
        maxThreads,
        queueCapacityPerThread);
  }

  @Bean
  @ConditionalOnMissingBean(OperationEventPublisher.class)
  public OperationEventPublisher operationEventPublisher(
      ObjectProvider<OperationEventSink> sinks, ObjectProvider<MeterRegistry> meterRegistry) {
    return new CompositeOperationEventPublisher(
        sinks.orderedStream().collect(Collectors.toList()), meterRegistry.getIfAvailable());
  }

  @Bean
  public TableMetricSpec statsDueAtSpec() {
    long dayMs = Duration.ofHours(24).toMillis();
    return TableMetricSpec.ageBuckets(
        OperationType.TABLE_STATS_COLLECTION, TableMetrics.DUE_AT, dayMs);
  }

  @Bean
  public TableMetricSpec ofdDueAtSpec() {
    long threeDaysMs = Duration.ofHours(72).toMillis();
    return TableMetricSpec.ageBuckets(
        OperationType.ORPHAN_FILES_DELETION, TableMetrics.DUE_AT, threeDaysMs);
  }

  @Bean
  public TableMetricSpec ofdDueBytesSpec() {
    long threeDaysMs = Duration.ofHours(72).toMillis();
    return TableMetricSpec.aggregateOnly(
        OperationType.ORPHAN_FILES_DELETION, TableMetrics.DUE_BYTES, threeDaysMs);
  }
}
