package com.linkedin.openhouse.optimizer.api.spec;

import java.time.Instant;
import java.util.Optional;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * One snapshot of a table's history, as the catalog publishes it on each commit. The counts come
 * from the snapshot's Iceberg summary; an absent count is 0.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class Snapshot {

  private long snapshotId;

  /** The snapshot this one was committed on top of; null for the table's first snapshot. */
  private Long parentId;

  /** When the snapshot was committed. */
  private Instant committedAt;

  /** Iceberg operation, such as {@code append}; null when the snapshot has none. */
  private String operation;

  private long addedDataFiles;

  private long deletedDataFiles;

  private long addedRecords;

  private long deletedRecords;

  private long addedDeleteFiles;

  private long removedDeleteFiles;

  /** Convert to the internal-model counterpart. */
  public com.linkedin.openhouse.optimizer.model.TableStatsDto.Snapshot toModel() {
    return com.linkedin.openhouse.optimizer.model.TableStatsDto.Snapshot.builder()
        .snapshotId(snapshotId)
        .parentId(Optional.ofNullable(parentId))
        .committedAt(committedAt)
        .operation(Optional.ofNullable(operation))
        .addedDataFiles(addedDataFiles)
        .deletedDataFiles(deletedDataFiles)
        .addedRecords(addedRecords)
        .deletedRecords(deletedRecords)
        .addedDeleteFiles(addedDeleteFiles)
        .removedDeleteFiles(removedDeleteFiles)
        .build();
  }

  /** Build the api-layer object from the internal-model counterpart. */
  public static Snapshot fromModel(
      com.linkedin.openhouse.optimizer.model.TableStatsDto.Snapshot m) {
    return Snapshot.builder()
        .snapshotId(m.getSnapshotId())
        .parentId(m.getParentId().orElse(null))
        .committedAt(m.getCommittedAt())
        .operation(m.getOperation().orElse(null))
        .addedDataFiles(m.getAddedDataFiles())
        .deletedDataFiles(m.getDeletedDataFiles())
        .addedRecords(m.getAddedRecords())
        .deletedRecords(m.getDeletedRecords())
        .addedDeleteFiles(m.getAddedDeleteFiles())
        .removedDeleteFiles(m.getRemovedDeleteFiles())
        .build();
  }
}
