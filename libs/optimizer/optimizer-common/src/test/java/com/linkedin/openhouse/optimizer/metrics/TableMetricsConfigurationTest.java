package com.linkedin.openhouse.optimizer.metrics;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

import com.linkedin.openhouse.optimizer.model.OperationTypeDto;
import com.linkedin.openhouse.optimizer.model.TableMetricDto;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

class TableMetricsConfigurationTest {

  private final ApplicationContextRunner contextRunner =
      new ApplicationContextRunner().withUserConfiguration(TableMetricsConfiguration.class);

  @Test
  void defaultConfigRegistersSafeNoOpPublisherWithNoExternalSinks() {
    contextRunner.run(
        context -> {
          assertThat(context).hasSingleBean(TableMetricsPublisher.class);
          assertThat(context).doesNotHaveBean(TableMetricsSink.class);
          context
              .getBean(TableMetricsPublisher.class)
              .publish(
                  List.of(
                      TableMetricDto.builder()
                          .cluster("holdem")
                          .tableUuid("u1")
                          .databaseName("db1")
                          .tableName("t1")
                          .source(OperationTypeDto.TABLE_STATS_COLLECTION.name())
                          .observedAt(Instant.now())
                          .metric(TableMetrics.DUE_AT)
                          .value(null)
                          .unit(TableMetrics.UNIT_EPOCH_MS)
                          .build()));
        });
  }

  @Test
  void customSinkBeanIsAutoDiscoveredAndWiredWithMeterRegistry() {
    List<TableMetricDto> captured = new ArrayList<>();
    CountDownLatch delivered = new CountDownLatch(1);
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    contextRunner
        .withBean(MeterRegistry.class, () -> registry)
        .withBean(
            "customKafkaSink",
            TableMetricsSink.class,
            () ->
                metrics -> {
                  captured.addAll(metrics);
                  delivered.countDown();
                })
        .run(
            context -> {
              assertThat(context.getBeansOfType(TableMetricsSink.class)).hasSize(1);
              TableMetricDto obs =
                  TableMetricDto.builder()
                      .cluster("war")
                      .tableUuid("u1")
                      .databaseName("db1")
                      .tableName("t1")
                      .source(OperationTypeDto.ORPHAN_FILES_DELETION.name())
                      .observedAt(Instant.now())
                      .metric(TableMetrics.DUE_BYTES)
                      .value(1024.0)
                      .unit(TableMetrics.UNIT_BYTES)
                      .build();
              context.getBean(TableMetricsPublisher.class).publish(List.of(obs));
              assertThat(delivered.await(2, TimeUnit.SECONDS)).isTrue();
              assertThat(captured).containsExactly(obs);
            });
  }

  @Test
  void customPublisherBeanReplacesDefault() {
    TableMetricsPublisher custom = mock(TableMetricsPublisher.class);
    contextRunner
        .withBean("deploymentPublisher", TableMetricsPublisher.class, () -> custom)
        .run(
            context -> {
              assertThat(context).hasSingleBean(TableMetricsPublisher.class);
              assertThat(context.getBean(TableMetricsPublisher.class)).isSameAs(custom);
            });
  }

  @Test
  void throwingSinkInSpringContextRecordsErrorMetric() {
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    TableMetricsSink failingSink =
        metrics -> {
          throw new RuntimeException("sink down");
        };
    contextRunner
        .withBean(MeterRegistry.class, () -> registry)
        .withBean("failingSink", TableMetricsSink.class, () -> failingSink)
        .run(
            context -> {
              TableMetricDto obs =
                  TableMetricDto.builder()
                      .cluster("war")
                      .tableUuid("u1")
                      .databaseName("db1")
                      .tableName("t1")
                      .source(OperationTypeDto.ORPHAN_FILES_DELETION.name())
                      .observedAt(Instant.now())
                      .metric(TableMetrics.DUE_BYTES)
                      .value(1024.0)
                      .unit(TableMetrics.UNIT_BYTES)
                      .build();
              context.getBean(TableMetricsPublisher.class).publish(List.of(obs));
              String sinkName = failingSink.getClass().getSimpleName();
              long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
              while (registry
                          .counter(
                              CompositeTableMetricsPublisher.METRIC_SINK_ERRORS,
                              "sink",
                              sinkName,
                              "reason",
                              CompositeTableMetricsPublisher.REASON_ERROR)
                          .count()
                      < 1.0
                  && System.nanoTime() < deadline) {
                Thread.sleep(10);
              }
              assertThat(
                      registry
                          .counter(
                              CompositeTableMetricsPublisher.METRIC_SINK_ERRORS,
                              "sink",
                              sinkName,
                              "reason",
                              CompositeTableMetricsPublisher.REASON_ERROR)
                          .count())
                  .isEqualTo(1.0);
            });
  }
}
