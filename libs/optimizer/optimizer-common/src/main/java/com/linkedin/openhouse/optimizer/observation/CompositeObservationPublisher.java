package com.linkedin.openhouse.optimizer.observation;

import com.linkedin.openhouse.optimizer.model.TableObservationDto;
import java.util.Collections;
import java.util.List;
import lombok.extern.slf4j.Slf4j;

/**
 * Fans out observation publications to every registered {@link ObservationSink} bean (DB, Kafka,
 * custom internal sinks). Each sink is isolated so a failure in one sink is logged without blocking
 * other sinks or failing the worker's operation callback.
 */
@Slf4j
public class CompositeObservationPublisher implements ObservationPublisher {

  private final List<ObservationSink> sinks;

  public CompositeObservationPublisher(List<ObservationSink> sinks) {
    this.sinks = sinks == null ? Collections.emptyList() : List.copyOf(sinks);
  }

  @Override
  public void publish(List<TableObservationDto> observations) {
    if (observations == null || observations.isEmpty() || sinks.isEmpty()) {
      return;
    }
    List<TableObservationDto> immutable = List.copyOf(observations);
    for (ObservationSink sink : sinks) {
      try {
        sink.publish(immutable);
      } catch (RuntimeException e) {
        log.warn(
            "ObservationSink {} failed to publish {} observation(s); continuing",
            sink.getClass().getSimpleName(),
            immutable.size(),
            e);
      }
    }
  }

  @Override
  public void deleteTable(String tableUuid) {
    if (tableUuid == null || sinks.isEmpty()) {
      return;
    }
    for (ObservationSink sink : sinks) {
      try {
        sink.deleteTable(tableUuid);
      } catch (RuntimeException e) {
        log.warn(
            "ObservationSink {} failed to delete observations for tableUuid={}; continuing",
            sink.getClass().getSimpleName(),
            tableUuid,
            e);
      }
    }
  }
}
