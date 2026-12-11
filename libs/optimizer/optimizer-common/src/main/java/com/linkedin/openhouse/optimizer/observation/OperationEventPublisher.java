package com.linkedin.openhouse.optimizer.observation;

import com.linkedin.openhouse.optimizer.model.OperationEventDto;
import java.util.Collections;
import java.util.List;

/**
 * Sink-agnostic entry point for publishing per-table operation lifecycle and failure debug events.
 */
public interface OperationEventPublisher {

  /** No-op publisher for callers or unit tests without any configured event sinks. */
  OperationEventPublisher NOOP = events -> {};

  /** Publish a batch of operation lifecycle events to all configured sinks. */
  void publish(List<OperationEventDto> events);

  /** Convenience overload for publishing a single operation lifecycle event. */
  default void publish(OperationEventDto event) {
    if (event != null) {
      publish(Collections.singletonList(event));
    }
  }
}
