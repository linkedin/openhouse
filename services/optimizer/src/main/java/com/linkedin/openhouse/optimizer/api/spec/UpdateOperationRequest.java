package com.linkedin.openhouse.optimizer.api.spec;

import com.fasterxml.jackson.annotation.JsonSetter;
import com.fasterxml.jackson.annotation.Nulls;
import java.util.Collections;
import java.util.List;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import lombok.NonNull;

/**
 * Request body for {@code POST /v1/optimizer/operations/{id}/update}.
 *
 * <p>Reports the outcome of a single operation update. The service looks up the operation row by
 * {@link #operationId} and records the result on that row.
 *
 * <p>A single Spark job typically processes N tables and yields N independent (status) outcomes —
 * one per operation. Callers issue one update request per operation; the service does not
 * bulk-update by job.
 *
 * <p>The remaining fields ({@link #tableUuid}, {@link #databaseName}, {@link #tableName}, {@link
 * #operationType}) are debug-only echo information. The server does not key off them; they are
 * preserved on log lines and traces so an operator looking at a failing update call can see which
 * (db, table, operation) the caller believed it was updating without joining back to the operation
 * row.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class UpdateOperationRequest {

  /** Operation row's UUID — the primary lookup key. */
  private String operationId;

  /** Terminal outcome for this single operation. */
  private HistoryStatus status;

  /** Debug echo: stable table identity the caller believed it was completing. */
  private String tableUuid;

  /** Debug echo: database name. */
  private String databaseName;

  /** Debug echo: table name. */
  private String tableName;

  /** Debug echo: operation type. */
  private OperationType operationType;

  /**
   * Why the operation failed ({@code ExceptionClass: message}), reported by the executor.
   * Null/ignored for {@code SUCCESS}. A temporary debugging aid so a failing table can be diagnosed
   * without pulling Spark executor logs; bounded to the column length (truncated server-side).
   */
  private String failureReason;

  /**
   * Optional truncated stack trace from the worker when {@code status == FAILED} (bounded to 4096
   * chars server-side; ignored on {@code SUCCESS}). Published to {@code OperationEventPublisher}
   * for unified InLogs debugging without storing multi-KB blobs in MySQL.
   */
  private String failureStackTrace;

  /**
   * Optional generic {@code (metric, value, unit)} observations reported by the worker for this
   * operation. Enriched with table identity and published through the optimizer's sink-agnostic
   * {@code TableMetricsPublisher}.
   */
  @Builder.Default
  @NonNull
  @JsonSetter(nulls = Nulls.AS_EMPTY, contentNulls = Nulls.SKIP)
  private List<TableMetric> metrics = Collections.emptyList();
}
