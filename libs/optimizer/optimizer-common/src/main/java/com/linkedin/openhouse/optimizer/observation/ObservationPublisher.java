package com.linkedin.openhouse.optimizer.observation;

import com.linkedin.openhouse.optimizer.model.TableObservationDto;
import java.util.List;

/**
 * Sink-agnostic entry point for publishing per-table maintenance observations from any producer
 * (e.g. operation callbacks, metadata indexers, or disk indexers) and cleaning up current-state
 * observations on table drop.
 *
 * <p>Callers never know whether observations are persisted to MySQL, published to Kafka, or fanned
 * out to both.
 */
public interface ObservationPublisher {

  /** Publish observations to all configured {@link ObservationSink}s. */
  void publish(List<TableObservationDto> observations);

  /** Notify all configured {@link ObservationSink}s that {@code tableUuid} was dropped. */
  void deleteTable(String tableUuid);
}
