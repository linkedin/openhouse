package com.linkedin.openhouse.optimizer.metrics;

import com.linkedin.openhouse.optimizer.model.TableMetricDto;
import java.util.List;

/**
 * External destination SPI for per-table maintenance observations (for example, a Kafka topic for
 * InLogs / Kafka ETL). Current-state persistence to {@code table_metrics} runs inside the optimizer
 * database transaction; {@link TableMetricsSink} beans receive post-commit fan-out.
 *
 * <p>Register any Spring bean implementing this interface and {@link
 * CompositeTableMetricsPublisher} will fan out observations to it without changing any observation
 * producer.
 */
public interface TableMetricsSink {

  /**
   * Publish a non-empty batch of per-table maintenance observations.
   *
   * <p>Implementations should be idempotent for repeated deliveries of the same {@code (tableUuid,
   * source, metric, observedAt)}.
   */
  void publish(List<TableMetricDto> metrics);
}
