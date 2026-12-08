package com.linkedin.openhouse.optimizer.observation;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

import com.linkedin.openhouse.optimizer.model.ObservationUnitDto;
import com.linkedin.openhouse.optimizer.model.OperationTypeDto;
import com.linkedin.openhouse.optimizer.model.TableObservationDto;
import com.linkedin.openhouse.optimizer.repository.TableObservationsRepository;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

class ObservationConfigurationTest {

  private final ApplicationContextRunner contextRunner =
      new ApplicationContextRunner()
          .withUserConfiguration(MockRepositoryConfig.class, ObservationConfiguration.class);

  @Test
  void defaultConfigRegistersDbSinkAndCompositePublisher() {
    contextRunner
        .withPropertyValues("optimizer.observations.cluster-id=holdem")
        .run(
            context -> {
              assertThat(context).hasSingleBean(ObservationPublisher.class);
              assertThat(context).hasSingleBean(ObservationSink.class);
              assertThat(context.getBean(ObservationSink.class))
                  .isInstanceOf(DbObservationSink.class);
              assertThat(context.getBean(ObservationProperties.class).getClusterId())
                  .isEqualTo("holdem");
            });
  }

  @Test
  void dbSinkDisabledLeavesPublisherAsSafeNoOp() {
    contextRunner
        .withPropertyValues("optimizer.observations.db.enabled=false")
        .run(
            context -> {
              assertThat(context).hasSingleBean(ObservationPublisher.class);
              assertThat(context).doesNotHaveBean(ObservationSink.class);
              context
                  .getBean(ObservationPublisher.class)
                  .publish(
                      List.of(
                          TableObservationDto.builder()
                              .cluster("holdem")
                              .tableUuid("u1")
                              .databaseName("db1")
                              .tableName("t1")
                              .operationType(OperationTypeDto.TABLE_STATS_COLLECTION)
                              .observedAt(Instant.now())
                              .metric(ObservationMetrics.OVERDUE_TIME)
                              .value(0.0)
                              .unit(ObservationUnitDto.MS)
                              .build()));
            });
  }

  @Test
  void customSinkBeanIsAutoDiscoveredAlongsideDbSink() {
    List<TableObservationDto> captured = new ArrayList<>();
    contextRunner
        .withBean("customKafkaSink", ObservationSink.class, () -> captured::addAll)
        .run(
            context -> {
              assertThat(context.getBeansOfType(ObservationSink.class)).hasSize(2);
              TableObservationDto obs =
                  TableObservationDto.builder()
                      .cluster("war")
                      .tableUuid("u1")
                      .databaseName("db1")
                      .tableName("t1")
                      .operationType(OperationTypeDto.ORPHAN_FILES_DELETION)
                      .observedAt(Instant.now())
                      .metric(ObservationMetrics.OVERDUE_BYTES)
                      .value(1024.0)
                      .unit(ObservationUnitDto.BYTES)
                      .build();
              context.getBean(ObservationPublisher.class).publish(List.of(obs));
              assertThat(captured).containsExactly(obs);
            });
  }

  @Test
  void customPublisherBeanReplacesDefault() {
    ObservationPublisher custom = mock(ObservationPublisher.class);
    contextRunner
        .withBean("deploymentPublisher", ObservationPublisher.class, () -> custom)
        .run(
            context -> {
              assertThat(context).hasSingleBean(ObservationPublisher.class);
              assertThat(context.getBean(ObservationPublisher.class)).isSameAs(custom);
            });
  }

  @Configuration
  static class MockRepositoryConfig {
    @Bean
    TableObservationsRepository tableObservationsRepository() {
      return mock(TableObservationsRepository.class);
    }
  }
}
