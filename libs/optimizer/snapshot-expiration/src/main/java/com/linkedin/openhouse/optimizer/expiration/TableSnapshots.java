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
    long id;

    /**
     * Absent for the table's first snapshot and for the snapshot a table replace commits. After the
     * parent is expired, this still holds the parent's id, which then matches no snapshot in the
     * list.
     */
    @NonNull Optional<Long> parentId;

    @NonNull Instant createdAt;

    /** The Iceberg operation, such as {@code append}, {@code delete} or {@code replace}. */
    @NonNull Optional<String> operation;

    /**
     * The Iceberg snapshot summary, which counts the files and rows the commit added and removed.
     */
    @NonNull Map<String, String> summary;
  }

  /** A branch or tag. */
  @Value
  @Builder
  public static class Reference {
    @NonNull String name;

    long snapshotId;

    boolean branch;

    /** The reference's own age limit; empty means the table's. */
    @NonNull @Builder.Default Optional<Long> maxRefAgeMillis = Optional.empty();

    /** The branch's own snapshot age limit; empty means the expiration job's. */
    @NonNull @Builder.Default Optional<Long> maxSnapshotAgeMillis = Optional.empty();

    /** The branch's own minimum snapshots to keep; empty means the table's. */
    @NonNull @Builder.Default Optional<Integer> minSnapshotsToKeep = Optional.empty();
  }
}
