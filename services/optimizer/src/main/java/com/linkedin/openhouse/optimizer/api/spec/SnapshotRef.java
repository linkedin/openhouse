package com.linkedin.openhouse.optimizer.api.spec;

import java.util.Optional;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/** One branch or tag of a table, with the history limits set on the ref itself. */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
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

  /** Convert to the internal-model counterpart. */
  public com.linkedin.openhouse.optimizer.model.TableStatsDto.SnapshotRef toModel() {
    return com.linkedin.openhouse.optimizer.model.TableStatsDto.SnapshotRef.builder()
        .name(name)
        .snapshotId(snapshotId)
        .branch(branch)
        .maxRefAgeMillis(Optional.ofNullable(maxRefAgeMillis))
        .maxSnapshotAgeMillis(Optional.ofNullable(maxSnapshotAgeMillis))
        .minSnapshotsToKeep(Optional.ofNullable(minSnapshotsToKeep))
        .build();
  }

  /** Build the api-layer object from the internal-model counterpart. */
  public static SnapshotRef fromModel(
      com.linkedin.openhouse.optimizer.model.TableStatsDto.SnapshotRef m) {
    return SnapshotRef.builder()
        .name(m.getName())
        .snapshotId(m.getSnapshotId())
        .branch(m.isBranch())
        .maxRefAgeMillis(m.getMaxRefAgeMillis().orElse(null))
        .maxSnapshotAgeMillis(m.getMaxSnapshotAgeMillis().orElse(null))
        .minSnapshotsToKeep(m.getMinSnapshotsToKeep().orElse(null))
        .build();
  }
}
