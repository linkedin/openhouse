package com.linkedin.openhouse.optimizer.observation;

import com.linkedin.openhouse.optimizer.db.OperationType;
import com.linkedin.openhouse.optimizer.repository.TableObservationsRepository;
import java.time.Duration;
import java.util.stream.Collectors;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Spring Boot wiring for the sink-agnostic observation pipeline and code-registered metric specs.
 *
 * <p>Deployments add external sinks (e.g. a LinkedIn Kafka {@link ObservationSink}) simply by
 * registering an {@link ObservationSink} bean — no bean-name convention is required, and {@link
 * #observationPublisher} automatically fans out to every registered sink.
 */
@Configuration
@EnableConfigurationProperties(ObservationProperties.class)
public class ObservationConfiguration {

  @Bean
  @ConditionalOnProperty(
      prefix = "optimizer.observations.db",
      name = "enabled",
      havingValue = "true",
      matchIfMissing = true)
  public ObservationSink dbObservationSink(TableObservationsRepository observationsRepository) {
    return new DbObservationSink(observationsRepository);
  }

  @Bean
  @ConditionalOnMissingBean(ObservationPublisher.class)
  public ObservationPublisher observationPublisher(ObjectProvider<ObservationSink> sinks) {
    return new CompositeObservationPublisher(sinks.orderedStream().collect(Collectors.toList()));
  }

  @Bean
  public ObservationMetricSpec statsOverdueTimeSpec() {
    long dayMs = Duration.ofHours(24).toMillis();
    return ObservationMetricSpec.lte(
        OperationType.TABLE_STATS_COLLECTION, ObservationMetrics.OVERDUE_TIME, dayMs, dayMs);
  }

  @Bean
  public ObservationMetricSpec ofdOverdueTimeSpec() {
    long threeDaysMs = Duration.ofHours(72).toMillis();
    return ObservationMetricSpec.lte(
        OperationType.ORPHAN_FILES_DELETION,
        ObservationMetrics.OVERDUE_TIME,
        threeDaysMs,
        threeDaysMs);
  }

  @Bean
  public ObservationMetricSpec ofdOverdueBytesSpec() {
    long threeDaysMs = Duration.ofHours(72).toMillis();
    return ObservationMetricSpec.aggregateOnly(
        OperationType.ORPHAN_FILES_DELETION, ObservationMetrics.OVERDUE_BYTES, threeDaysMs);
  }
}
