package com.linkedin.openhouse.optimizer.observation;

import com.linkedin.openhouse.optimizer.model.OperationEventDto;
import java.util.List;

/**
 * Destination SPI for unified per-table operation lifecycle and failure debug events (for example,
 * a Kafka topic ingested into InLogs).
 *
 * <p>Register any Spring bean implementing this interface and {@link
 * CompositeOperationEventPublisher} will fan out events to it without changing any producer.
 */
public interface OperationEventSink {

  /** Publish a non-empty batch of operation lifecycle events. */
  void publish(List<OperationEventDto> events);
}
