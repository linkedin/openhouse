package com.linkedin.openhouse.optimizer.metrics;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;

import com.linkedin.openhouse.optimizer.model.OperationTypeDto;
import com.linkedin.openhouse.optimizer.model.TableMetricDto;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import reactor.core.scheduler.Scheduler;
import reactor.core.scheduler.Schedulers;

class CompositeTableMetricsPublisherTest {

  private static TableMetricDto sampleObservation() {
    return TableMetricDto.builder()
        .tableUuid("uuid-1")
        .databaseName("db1")
        .tableName("tbl1")
        .source(OperationTypeDto.ORPHAN_FILES_DELETION.name())
        .observedAt(Instant.parse("2026-12-08T00:00:00Z"))
        .metric(TableMetrics.DUE_AT)
        .value(null)
        .unit(TableMetrics.UNIT_EPOCH_MS)
        .jobId("job-1")
        .build();
  }

  @Test
  void publish_fansOutToAllSinks() {
    List<TableMetricDto> dbReceived = new ArrayList<>();
    List<TableMetricDto> kafkaReceived = new ArrayList<>();
    TableMetricsSink dbSink = dbReceived::addAll;
    TableMetricsSink kafkaSink = kafkaReceived::addAll;

    CompositeTableMetricsPublisher publisher =
        new CompositeTableMetricsPublisher(
            List.of(dbSink, kafkaSink), null, Duration.ofSeconds(5), Schedulers.immediate());
    TableMetricDto obs = sampleObservation();

    publisher.publish(List.of(obs));

    assertThat(dbReceived).containsExactly(obs);
    assertThat(kafkaReceived).containsExactly(obs);
  }

  @Test
  void publish_isolatesFailingSinkAndMetersErrors() {
    TableMetricsSink failingSink = mock(TableMetricsSink.class);
    TableMetricsSink healthySink = mock(TableMetricsSink.class);
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    List<TableMetricDto> batch = List.of(sampleObservation(), sampleObservation());
    doThrow(new RuntimeException("kafka down")).when(failingSink).publish(batch);

    CompositeTableMetricsPublisher publisher =
        new CompositeTableMetricsPublisher(
            List.of(failingSink, healthySink),
            registry,
            Duration.ofSeconds(5),
            Schedulers.immediate());

    publisher.publish(batch);

    verify(failingSink).publish(batch);
    verify(healthySink).publish(batch);
    String sinkName = failingSink.getClass().getSimpleName();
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
    assertThat(
            registry
                .counter(
                    CompositeTableMetricsPublisher.METRIC_SINK_DROPPED,
                    "sink",
                    sinkName,
                    "reason",
                    CompositeTableMetricsPublisher.REASON_ERROR)
                .count())
        .isEqualTo(2.0);
  }

  @Test
  void publish_slowSinkTimesOutWithoutBlockingSibling() throws InterruptedException {
    CountDownLatch fastDone = new CountDownLatch(1);
    CountDownLatch slowInterrupted = new CountDownLatch(1);
    TableMetricsSink slowSink =
        metrics -> {
          try {
            Thread.sleep(5_000);
          } catch (InterruptedException e) {
            slowInterrupted.countDown();
            Thread.currentThread().interrupt();
          }
        };
    TableMetricsSink fastSink = metrics -> fastDone.countDown();
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    CompositeTableMetricsPublisher publisher =
        new CompositeTableMetricsPublisher(
            List.of(slowSink, fastSink), registry, Duration.ofMillis(100), 2, 16);
    try {
      publisher.publish(List.of(sampleObservation()));
      assertThat(fastDone.await(2, TimeUnit.SECONDS)).isTrue();
      assertThat(slowInterrupted.await(2, TimeUnit.SECONDS)).isTrue();
      String slowName = slowSink.getClass().getSimpleName();
      long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
      while (registry
                  .counter(
                      CompositeTableMetricsPublisher.METRIC_SINK_ERRORS,
                      "sink",
                      slowName,
                      "reason",
                      CompositeTableMetricsPublisher.REASON_TIMEOUT)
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
                      slowName,
                      "reason",
                      CompositeTableMetricsPublisher.REASON_TIMEOUT)
                  .count())
          .isEqualTo(1.0);
    } finally {
      publisher.destroy();
    }
  }

  @Test
  void publish_fullQueueRejectsAndMetersDrop() throws InterruptedException {
    CountDownLatch running = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    TableMetricsSink blockingSink =
        metrics -> {
          running.countDown();
          try {
            release.await(5, TimeUnit.SECONDS);
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          }
        };
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    Scheduler tiny = Schedulers.newBoundedElastic(1, 1, "test-reject", 10, true);
    CompositeTableMetricsPublisher publisher =
        new CompositeTableMetricsPublisher(
            List.of(blockingSink), registry, Duration.ofSeconds(5), tiny);
    try {
      // 1st task occupies the single worker thread; 2nd fills its 1-slot queue; 3rd is rejected.
      publisher.publish(List.of(sampleObservation()));
      assertThat(running.await(2, TimeUnit.SECONDS)).isTrue();
      publisher.publish(List.of(sampleObservation()));
      publisher.publish(List.of(sampleObservation()));

      String sinkName = blockingSink.getClass().getSimpleName();
      assertThat(
              registry
                  .counter(
                      CompositeTableMetricsPublisher.METRIC_SINK_ERRORS,
                      "sink",
                      sinkName,
                      "reason",
                      CompositeTableMetricsPublisher.REASON_REJECTED)
                  .count())
          .isEqualTo(1.0);
    } finally {
      release.countDown();
      tiny.dispose();
    }
  }

  @Test
  void publish_nullOrEmpty_throws() {
    TableMetricsSink sink = mock(TableMetricsSink.class);
    CompositeTableMetricsPublisher publisher =
        new CompositeTableMetricsPublisher(
            List.of(sink), null, Duration.ofSeconds(5), Schedulers.immediate());

    assertThatThrownBy(() -> publisher.publish(null)).isInstanceOf(NullPointerException.class);
    assertThatThrownBy(() -> publisher.publish(Collections.emptyList()))
        .isInstanceOf(IllegalArgumentException.class);

    verifyNoInteractions(sink);
  }

  @Test
  void publish_noSinksRegistered_isNoOp() {
    CompositeTableMetricsPublisher publisher =
        new CompositeTableMetricsPublisher(Collections.emptyList());

    publisher.publish(List.of(sampleObservation()));
    publisher.destroy();
  }
}
