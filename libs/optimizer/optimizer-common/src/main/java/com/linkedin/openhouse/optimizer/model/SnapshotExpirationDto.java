package com.linkedin.openhouse.optimizer.model;

import com.linkedin.openhouse.optimizer.db.SnapshotExpirationRow;
import java.time.Instant;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * A table's snapshot expiration assessment: whether snapshot expiration has work now, and when it
 * next will if the table does not change.
 */
@Data
@Builder(toBuilder = true)
@NoArgsConstructor
@AllArgsConstructor
public class SnapshotExpirationDto {
  private String tableUuid;
  private String databaseName;
  private String tableName;

  /** When the assessed metadata was committed. */
  private Instant metadataUpdatedAt;

  private Instant assessedAt;

  /**
   * Earliest moment a snapshot that still reaches deleted data became removable; null when none was
   * removable at assessment.
   */
  private Instant expirableSince;

  /**
   * When the next snapshot that still reaches deleted data becomes removable if the table does not
   * change; null when none will.
   */
  private Instant nextDueAt;

  /** Whether a retained snapshot can still see data that a later commit removed. */
  private boolean retainedDeletes;

  /**
   * Whether this assessment replaces {@code stored}: it read newer metadata, or the same metadata
   * at the same time or later.
   */
  public boolean supersedes(SnapshotExpirationDto stored) {
    return metadataUpdatedAt.isAfter(stored.getMetadataUpdatedAt())
        || (metadataUpdatedAt.equals(stored.getMetadataUpdatedAt())
            && !assessedAt.isBefore(stored.getAssessedAt()));
  }

  public SnapshotExpirationRow toRow() {
    return SnapshotExpirationRow.builder()
        .tableUuid(tableUuid)
        .databaseName(databaseName)
        .tableName(tableName)
        .metadataUpdatedAt(metadataUpdatedAt)
        .assessedAt(assessedAt)
        .expirableSince(expirableSince)
        .nextDueAt(nextDueAt)
        .retainedDeletes(retainedDeletes)
        .build();
  }

  public static SnapshotExpirationDto fromRow(SnapshotExpirationRow row) {
    return SnapshotExpirationDto.builder()
        .tableUuid(row.getTableUuid())
        .databaseName(row.getDatabaseName())
        .tableName(row.getTableName())
        .metadataUpdatedAt(row.getMetadataUpdatedAt())
        .assessedAt(row.getAssessedAt())
        .expirableSince(row.getExpirableSince())
        .nextDueAt(row.getNextDueAt())
        .retainedDeletes(row.isRetainedDeletes())
        .build();
  }
}
