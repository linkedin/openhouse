package com.linkedin.openhouse.optimizer.api.spec;

import com.linkedin.openhouse.optimizer.model.TableOperationsHistoryDto;
import java.time.Instant;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/** Worker result for a retained operation. */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class TableOperationsHistory {

  /** Same UUID as the originating {@code table_operations.id}; supplied by the caller. */
  private String id;

  /** Stable table identity from the Tables Service. */
  private String tableUuid;

  /** Denormalized database name for display. */
  private String databaseName;

  /** Denormalized table name for display. */
  private String tableName;

  /** The type of maintenance operation that ran. */
  private OperationType operationType;

  /** When the operation completed, as recorded by the complete endpoint. */
  private Instant completedAt;

  /** {@code SUCCESS} or {@code FAILED}. */
  private HistoryStatus status;

  /** Why the operation failed, as reported by the executor; {@code null} for SUCCESS. */
  private String failureReason;

  /** Build a wire DTO from the internal-model counterpart. */
  public static TableOperationsHistory fromModel(TableOperationsHistoryDto h) {
    if (h == null) {
      return null;
    }
    return TableOperationsHistory.builder()
        .id(h.getId())
        .tableUuid(h.getTableUuid())
        .databaseName(h.getDatabaseName())
        .tableName(h.getTableName())
        .operationType(OperationType.fromModel(h.getOperationType()))
        .completedAt(h.getCompletedAt())
        .status(HistoryStatus.fromModel(h.getStatus()))
        .failureReason(h.getFailureReason())
        .build();
  }
}
