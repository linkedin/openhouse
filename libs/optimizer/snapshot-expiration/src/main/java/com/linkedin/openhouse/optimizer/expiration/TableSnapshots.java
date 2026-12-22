package com.linkedin.openhouse.optimizer.expiration;

import java.time.Instant;
import java.util.Arrays;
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

  private static final String DELETE_OPERATION = "delete";
  private static final String REPLACE_OPERATION = "replace";
  private static final List<String> REMOVAL_COUNTS =
      Arrays.asList(
          "deleted-data-files",
          "deleted-records",
          "added-delete-files",
          "added-position-deletes",
          "added-equality-deletes");

  /**
   * Whether a commit with this Iceberg operation and snapshot summary removed rows: a delete, or an
   * overwrite that removed data files or rows or added delete files (merge-on-read). A replace,
   * such as compaction, rewrites the same rows and removes none.
   */
  public static boolean removesData(String operation, Map<String, String> summary) {
    if (REPLACE_OPERATION.equals(operation)) {
      return false;
    }
    return DELETE_OPERATION.equals(operation)
        || REMOVAL_COUNTS.stream().map(summary::get).anyMatch(TableSnapshots::positive);
  }

  private static boolean positive(String count) {
    try {
      return count != null && Long.parseLong(count.trim()) > 0;
    } catch (NumberFormatException malformed) {
      return false;
    }
  }

  /** One snapshot in the table's history. */
  @Value
  @Builder
  public static class Snapshot {
    long snapshotId;

    /** Absent for the first snapshot, or when the parent was already expired. */
    Long parentSnapshotId;

    @NonNull Instant createdAt;

    /** Whether this commit removed rows; see {@link TableSnapshots#removesData}. */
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
