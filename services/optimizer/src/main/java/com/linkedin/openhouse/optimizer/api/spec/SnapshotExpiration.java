package com.linkedin.openhouse.optimizer.api.spec;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.linkedin.openhouse.optimizer.model.SnapshotExpirationDto;
import java.time.Instant;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * Whether snapshot expiration has work on a table, read from its snapshot list. Sent with the
 * commit's stats.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
@JsonIgnoreProperties(ignoreUnknown = true)
public class SnapshotExpiration {
  /** When the assessed metadata was committed; orders assessments of the same table. */
  private Instant metadataUpdatedAt;

  /** When the assessment was made. */
  private Instant assessedAt;

  /** Earliest moment among items removable at assessment; absent when nothing was removable. */
  private Instant expirableSince;

  /** When the next item becomes removable if the table does not change; absent when none will. */
  private Instant nextDueAt;

  /** Whether a retained snapshot removed data that an older retained snapshot still references. */
  private boolean retainedDeletes;

  public static SnapshotExpiration fromModel(SnapshotExpirationDto model) {
    return SnapshotExpiration.builder()
        .metadataUpdatedAt(model.getMetadataUpdatedAt())
        .assessedAt(model.getAssessedAt())
        .expirableSince(model.getExpirableSince())
        .nextDueAt(model.getNextDueAt())
        .retainedDeletes(model.isRetainedDeletes())
        .build();
  }

  public SnapshotExpirationDto toModel(String tableUuid, String databaseName, String tableName) {
    return SnapshotExpirationDto.builder()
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
}
