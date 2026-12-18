package com.linkedin.openhouse.optimizer.metrics;

import com.linkedin.openhouse.optimizer.model.TableMetricDto;
import java.util.List;

/**
 * Sink-agnostic entry point for fanning out per-table maintenance observations to external
 * post-commit sinks (e.g. Kafka) from any observation producer.
 */
public interface TableMetricsPublisher {

  /** Publish observations to all configured {@link TableMetricsSink}s. */
  void publish(List<TableMetricDto> metrics);
}
