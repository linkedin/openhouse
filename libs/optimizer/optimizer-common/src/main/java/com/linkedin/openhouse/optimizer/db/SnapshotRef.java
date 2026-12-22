package com.linkedin.openhouse.optimizer.db;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/** One branch or tag of a table. Serialized as JSON into the {@code refs} column. */
@Data
@Builder(toBuilder = true)
@NoArgsConstructor
@AllArgsConstructor
@JsonIgnoreProperties(ignoreUnknown = true)
public class SnapshotRef {

  private String name;

  /** The snapshot the ref points to. */
  private long snapshotId;

  /** True for a branch, false for a tag. */
  private boolean branch;

  /** Null when the ref does not set it. */
  private Long maxRefAgeMillis;

  /** Set on branches only; null when the branch does not set it. */
  private Long maxSnapshotAgeMillis;

  /** Set on branches only; null when the branch does not set it. */
  private Integer minSnapshotsToKeep;
}
