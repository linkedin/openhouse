package com.linkedin.openhouse.optimizer.metrics;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;

import com.linkedin.openhouse.optimizer.model.OperationEventDto;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import org.junit.jupiter.api.Test;

class CompositeOperationEventPublisherTest {

  private static OperationEventDto sampleEvent() {
    return OperationEventDto.builder()
        .cluster("openhouse-dr")
        .operationId("op-1")
        .tableUuid("uuid-1")
        .databaseName("u_growth")
        .tableName("events")
        .operationType("ORPHAN_FILES_DELETION")
        .eventType(OperationEventDto.EventType.FAILED)
        .eventTime(Instant.parse("2026-12-10T00:00:00Z"))
        .jobId("job-1")
        .attempts(2)
        .failureReason("java.lang.IllegalStateException: corrupt manifest")
        .failureStackTrace(
            "java.lang.IllegalStateException: corrupt manifest\n\tat Foo.bar(Foo.java:10)")
        .build();
  }

  @Test
  void publishFansOutToAllSinks() {
    List<OperationEventDto> first = new ArrayList<>();
    List<OperationEventDto> second = new ArrayList<>();
    CompositeOperationEventPublisher publisher =
        new CompositeOperationEventPublisher(List.of(first::addAll, second::addAll));

    OperationEventDto event = sampleEvent();
    publisher.publish(event);

    assertThat(first).containsExactly(event);
    assertThat(second).containsExactly(event);
  }

  @Test
  void publishIsolatesFailingSinkAndMetersErrors() {
    OperationEventSink failing = mock(OperationEventSink.class);
    OperationEventSink healthy = mock(OperationEventSink.class);
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    List<OperationEventDto> batch = List.of(sampleEvent(), sampleEvent());
    doThrow(new RuntimeException("kafka down")).when(failing).publish(batch);

    CompositeOperationEventPublisher publisher =
        new CompositeOperationEventPublisher(List.of(failing, healthy), registry);

    publisher.publish(batch);

    verify(failing).publish(batch);
    verify(healthy).publish(batch);
    String sinkName = failing.getClass().getSimpleName();
    assertThat(
            registry
                .counter(CompositeOperationEventPublisher.METRIC_SINK_ERRORS, "sink", sinkName)
                .count())
        .isEqualTo(1.0);
    assertThat(
            registry
                .counter(CompositeOperationEventPublisher.METRIC_SINK_DROPPED, "sink", sinkName)
                .count())
        .isEqualTo(2.0);
  }

  @Test
  void publishEmptyOrNullIsNoOp() {
    OperationEventSink sink = mock(OperationEventSink.class);
    CompositeOperationEventPublisher publisher =
        new CompositeOperationEventPublisher(List.of(sink));

    publisher.publish((List<OperationEventDto>) null);
    publisher.publish(Collections.emptyList());
    publisher.publish((OperationEventDto) null);

    verifyNoInteractions(sink);
  }
}
