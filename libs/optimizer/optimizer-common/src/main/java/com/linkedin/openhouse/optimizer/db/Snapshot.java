package com.linkedin.openhouse.optimizer.db;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/** One snapshot of a table's history. Serialized as JSON into the {@code snapshots} column. */
@Data
@Builder(toBuilder = true)
@NoArgsConstructor
@AllArgsConstructor
@JsonIgnoreProperties(ignoreUnknown = true)
public class Snapshot {

  private long snapshotId;

  /** The snapshot this one was committed on top of; null for the table's first snapshot. */
  private Long parentId;

  /** When the snapshot was committed, in epoch milliseconds. */
  private long committedAtMillis;

  /** Iceberg operation, such as {@code append}; null when the snapshot has none. */
  private String operation;

  private long addedDataFiles;

  private long deletedDataFiles;

  private long addedRecords;

  private long deletedRecords;

  private long addedDeleteFiles;

  private long removedDeleteFiles;
}
