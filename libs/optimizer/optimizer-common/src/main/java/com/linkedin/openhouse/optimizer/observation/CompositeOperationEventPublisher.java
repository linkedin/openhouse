package com.linkedin.openhouse.optimizer.observation;

import com.linkedin.openhouse.optimizer.model.OperationEventDto;
import java.util.Collections;
import java.util.List;
import lombok.extern.slf4j.Slf4j;

/**
 * Default {@link OperationEventPublisher} that fans out each batch to every registered {@link
 * OperationEventSink}. One failing sink is logged and never blocks the remaining sinks or the
 * optimizer transaction that triggered it.
 */
@Slf4j
public class CompositeOperationEventPublisher implements OperationEventPublisher {

  private final List<OperationEventSink> sinks;

  public CompositeOperationEventPublisher(List<OperationEventSink> sinks) {
    this.sinks = sinks == null ? Collections.emptyList() : List.copyOf(sinks);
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
        log.error(
            "OperationEventSink {} failed to publish {} event(s)",
            sink.getClass().getSimpleName(),
            events.size(),
            e);
      }
    }
  }
}
