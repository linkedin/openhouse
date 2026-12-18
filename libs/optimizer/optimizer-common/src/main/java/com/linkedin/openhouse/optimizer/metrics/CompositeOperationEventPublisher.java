package com.linkedin.openhouse.optimizer.metrics;

import com.linkedin.openhouse.optimizer.model.OperationEventDto;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.Collections;
import java.util.List;
import lombok.extern.slf4j.Slf4j;
import org.springframework.lang.Nullable;

/**
 * Default {@link OperationEventPublisher} that fans out each batch to every registered {@link
 * OperationEventSink}. One failing sink never blocks sibling sinks or the optimizer transaction
 * that triggered it; failures are logged at {@code ERROR} and metered via Micrometer counters so
 * broken sinks are alertable.
 */
@Slf4j
public class CompositeOperationEventPublisher implements OperationEventPublisher {

  static final String METRIC_SINK_ERRORS = "optimizer.operation.event.sink.errors";
  static final String METRIC_SINK_DROPPED = "optimizer.operation.event.sink.dropped";

  private final List<OperationEventSink> sinks;
  @Nullable private final MeterRegistry meterRegistry;

  public CompositeOperationEventPublisher(List<OperationEventSink> sinks) {
    this(sinks, null);
  }

  public CompositeOperationEventPublisher(
      List<OperationEventSink> sinks, @Nullable MeterRegistry meterRegistry) {
    this.sinks = sinks == null ? Collections.emptyList() : List.copyOf(sinks);
    this.meterRegistry = meterRegistry;
  }

  @Override
  public void publish(List<OperationEventDto> events) {
    if (events == null || events.isEmpty() || sinks.isEmpty()) {
      return;
    }
    for (OperationEventSink sink : sinks) {
      try {
        sink.publish(events);
      } catch (Exception e) {
        String sinkName = sink.getClass().getSimpleName();
        if (meterRegistry != null) {
          meterRegistry.counter(METRIC_SINK_ERRORS, "sink", sinkName).increment();
          meterRegistry.counter(METRIC_SINK_DROPPED, "sink", sinkName).increment(events.size());
        }
        log.error(
            "OperationEventSink {} failed to publish {} event(s)", sinkName, events.size(), e);
      }
    }
  }
}
