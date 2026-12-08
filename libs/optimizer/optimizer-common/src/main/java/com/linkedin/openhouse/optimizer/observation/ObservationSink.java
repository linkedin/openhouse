package com.linkedin.openhouse.optimizer.observation;

import com.linkedin.openhouse.optimizer.model.TableObservationDto;
import java.util.List;

/**
 * Destination SPI for per-table maintenance observations (for example, the optimizer database for
 * 5-minute MDM export, or a Kafka topic for InLogs / Kafka ETL).
 *
 * <p>Register any Spring bean implementing this interface and {@link CompositeObservationPublisher}
 * will fan out observations to it without changing the callback service.
 */
public interface ObservationSink {

  /**
   * Publish a non-empty batch of observations for a table operation.
   *
   * <p>Implementations should be idempotent for repeated deliveries of the same {@code (tableUuid,
   * operationType, metric, observedAt)}.
   */
  void publish(List<TableObservationDto> observations);

  /**
   * Remove current-state observations for a dropped table so stale rows do not linger in
   * state-backed sinks. Append-only sinks (such as Kafka) may keep the default no-op.
   */
  default void deleteTable(String tableUuid) {}
}
