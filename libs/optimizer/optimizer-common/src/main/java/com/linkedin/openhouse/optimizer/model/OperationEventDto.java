package com.linkedin.openhouse.optimizer.model;

import java.time.Instant;
import lombok.Builder;
import lombok.Value;

/**
 * Unified per-table operation lifecycle and failure event emitted by the optimizer control plane.
 *
 * <p>Published through {@link com.linkedin.openhouse.optimizer.observation.OperationEventPublisher}
 * to all configured {@link com.linkedin.openhouse.optimizer.observation.OperationEventSink} beans
 * (for example, a LinkedIn Kafka sink powering a single InLogs debug table across both YARN and
 * KJP).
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
  String operationId;
  String tableUuid;
  String databaseName;
  String tableName;
  String scope;
  EventType eventType;
  Instant eventTime;
  String jobId;
  int attempts;
  String failureReason;
  String failureStackTrace;
}
