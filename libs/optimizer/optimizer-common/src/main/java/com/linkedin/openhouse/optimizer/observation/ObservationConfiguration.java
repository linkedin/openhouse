package com.linkedin.openhouse.optimizer.observation;

import com.linkedin.openhouse.optimizer.repository.TableObservationsRepository;
import java.util.stream.Collectors;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Spring Boot wiring for the sink-agnostic observation pipeline.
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
}
