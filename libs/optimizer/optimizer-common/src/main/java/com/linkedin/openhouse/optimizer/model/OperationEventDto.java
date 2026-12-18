package com.linkedin.openhouse.optimizer.model;

import java.time.Instant;
import java.util.Map;
import lombok.Builder;
import lombok.NonNull;
import lombok.Value;

/**
 * Append-only per-table operation history event emitted by the optimizer control plane.
 *
 * <p>Published through {@link com.linkedin.openhouse.optimizer.metrics.OperationEventPublisher} to
 * all configured {@link com.linkedin.openhouse.optimizer.metrics.OperationEventSink} beans (for
 * example, a LinkedIn Kafka sink powering the append-only operations table in InLogs and Kafka ETL
 * for debugging and per-table TCO).
 */
@Value
@Builder(toBuilder = true)
public class OperationEventDto {

  public enum EventType {
    /** Worker reported terminal success on its completion callback. */
    SUCCEEDED,
    /** Worker reported terminal failure (with reason and optional truncated stack trace). */
    FAILED,
    /** Operation crossed its stale-timeout deadline without ever calling back (e.g. driver OOM). */
    TIMED_OUT,
    /** Scheduler failed to launch the batched job through the Jobs Service. */
    LAUNCH_FAILED
  }

  String cluster;
  @NonNull String operationId;
  @NonNull String tableUuid;
  @NonNull String databaseName;
  @NonNull String tableName;
  @NonNull String operationType;
  @NonNull EventType eventType;
  @NonNull Instant eventTime;
  String jobId;
  int attempts;
  String failureReason;
  String failureStackTrace;
  /**
   * Per-run compute and I/O metrics (e.g. {@code wall_time_ms}, {@code est_mb_sec}, {@code
   * bytes_read}).
   */
  Map<String, Double> runMetrics;
}
