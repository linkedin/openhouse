package com.linkedin.openhouse.optimizer.expiration;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import lombok.Builder;
import lombok.NonNull;
import lombok.Value;

/**
 * The parts of a table's metadata that decide snapshot expiration: its snapshots, its branches and
 * tags, and its properties. Each caller builds it from its own Iceberg version's metadata, so this
 * library does not depend on Iceberg.
 */
@Value
@Builder
public class TableSnapshots {
  /** When the metadata was committed; orders two assessments of the same table. */
  @NonNull Instant metadataUpdatedAt;

  @NonNull List<Snapshot> snapshots;

  /** Every branch and tag, including {@code main}. */
  @NonNull List<Reference> references;

  @NonNull Map<String, String> properties;

  /** One snapshot in the table's history. */
  @Value
  @Builder
  public static class Snapshot {
    long snapshotId;

    /** Absent for the first snapshot, or when the parent was already expired. */
    Long parentSnapshotId;

    @NonNull Instant createdAt;

    /**
     * Whether this snapshot removed data, so that its parent still references data the current
     * table no longer has.
     */
    boolean removedData;

    public Optional<Long> getParentSnapshotId() {
      return Optional.ofNullable(parentSnapshotId);
    }
  }

  /** A branch or tag. */
  @Value
  @Builder
  public static class Reference {
    @NonNull String name;

    long snapshotId;

    boolean branch;

    /** The reference's own age limit; absent means the table's. */
    Long maxRefAgeMillis;

    /** The branch's own minimum snapshots to keep; absent means the table's. */
    Integer minSnapshotsToKeep;

    public Optional<Long> getMaxRefAgeMillis() {
      return Optional.ofNullable(maxRefAgeMillis);
    }

    public Optional<Integer> getMinSnapshotsToKeep() {
      return Optional.ofNullable(minSnapshotsToKeep);
    }
  }
}
