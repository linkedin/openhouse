package com.linkedin.openhouse.optimizer.model;

import com.linkedin.openhouse.optimizer.db.TableOperationsRow;
import java.time.Instant;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/** A worker result projected from a completed operation. */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class TableOperationsHistoryDto {

  /** Same UUID as the originating live-operations row. */
  private String id;

  /** Stable table identity from the Tables Service. */
  private String tableUuid;

  /** Denormalized database name. */
  private String databaseName;

  /** Denormalized table name. */
  private String tableName;

  /** Operation type for this completed run. */
  private OperationTypeDto operationType;

  /** When the operation completed, as recorded by the complete endpoint. */
  private Instant completedAt;

  /** Terminal outcome: {@link HistoryStatusDto#SUCCESS} or {@link HistoryStatusDto#FAILED}. */
  private HistoryStatusDto status;

  /** Why the operation failed, as reported by the executor; {@code null} for SUCCESS. */
  private String failureReason;

  /** Project the worker response from the operation that owns the result. */
  public static TableOperationsHistoryDto fromRow(TableOperationsRow row) {
    return TableOperationsHistoryDto.builder()
        .id(row.getId())
        .tableUuid(row.getTableUuid())
        .databaseName(row.getDatabaseName())
        .tableName(row.getTableName())
        .operationType(OperationTypeDto.fromDb(row.getOperationType()))
        .completedAt(row.getCompletedAt())
        .status(HistoryStatusDto.fromDb(row.getOutcome()))
        .failureReason(row.getFailureReason())
        .build();
  }
}
