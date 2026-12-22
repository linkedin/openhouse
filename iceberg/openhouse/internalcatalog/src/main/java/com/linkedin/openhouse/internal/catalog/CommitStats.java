package com.linkedin.openhouse.internal.catalog;

import java.time.Instant;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import lombok.Builder;
import lombok.NonNull;
import lombok.Value;

/**
 * Neutral, transport-agnostic snapshot of the stats derived from a single catalog change.
 *
 * <p>Built by {@link CommitStatsPublishOperation} and handed to its {@link CommitStatsPublisher}.
 * Kept free of any optimizer-client types so the internal catalog does not depend on the optimizer
 * client; the publisher maps this to its own request. For a {@link CommitType#DROP} only the
 * identity ({@link #tableUuid}, {@link #databaseName}, {@link #tableName}) and {@link #commitType}
 * are set, and {@link #snapshots} and {@link #refs} are empty: a drop has no committed metadata, so
 * there are no stats to report.
 *
 * <p>The stats are split into three kinds:
 *
 * <ul>
 *   <li><b>Current state</b> ({@link #numCurrentFiles}, {@link #tableSizeBytes}) — point-in-time
 *       totals as of the committed snapshot.
 *   <li><b>Per-commit {@link Delta}</b> — what this specific commit added/removed.
 *   <li><b>Snapshot history</b> ({@link #snapshots}, {@link #refs}): every snapshot the committed
 *       metadata retains and every branch and tag, read on every commit with metadata.
 * </ul>
 *
 * <p>The current state and the delta are populated only when the commit produced a new snapshot.
 * For a commit that produced no new snapshot (e.g. stage-create/replace, metadata-only, or
 * replicated-table create), the current totals are {@code null} and {@link #delta} is {@code null}.
 * Note that a metadata-only commit therefore reports the <i>same</i> current state as the prior
 * commit; consumers must treat a {@code null} delta as "unknown", not as zero, since a naive
 * counter that sums deltas would be inaccurate across such commits.
 */
@Value
@Builder
public class CommitStats {

  /** Stable Iceberg table UUID (from {@code openhouse.tableUUID}). Never null. */
  String tableUuid;

  /**
   * What kind of change produced these stats. Lets the publisher react per kind — e.g. a {@link
   * CommitType#CATALOG_UPDATE} (rename) carries the new identity so the stats row is re-keyed to
   * the new name, and a {@link CommitType#DROP} lets it purge what it holds for the table. Never
   * null.
   */
  CommitType commitType;

  /** Database (namespace) name. */
  String databaseName;

  /** Table name. */
  String tableName;

  /** Storage root location of the table. */
  String tableLocation;

  /** OpenHouse table-version pointer at commit time. */
  String tableVersion;

  /** Total data files as of the committed snapshot; null when no current snapshot. */
  Long numCurrentFiles;

  /** Total on-disk size (bytes) as of the committed snapshot; null when no current snapshot. */
  Long tableSizeBytes;

  /**
   * What this commit changed. Null when the commit produced no new snapshot (metadata-only); a null
   * delta means "unknown", not zero.
   */
  Delta delta;

  /** Table properties at commit time (includes maintenance opt-in flags). */
  Map<String, String> tableProperties;

  /**
   * Every snapshot the committed metadata retains, in the metadata's order. Present for every
   * commit with metadata, including a metadata-only commit; empty for a drop.
   */
  @Builder.Default @NonNull List<Snapshot> snapshots = Collections.emptyList();

  /** Every branch and tag of the committed metadata, ordered by name; empty for a drop. */
  @Builder.Default @NonNull List<SnapshotRef> refs = Collections.emptyList();

  /** Per-commit delta metrics, derived from the committed snapshot's summary. */
  @Value
  @Builder
  public static class Delta {

    /** Data files added by this commit. */
    Long numFilesAdded;

    /** Data files removed by this commit. */
    Long numFilesDeleted;

    /** Bytes added by this commit. */
    Long addedSizeBytes;

    /** Bytes removed by this commit. */
    Long deletedSizeBytes;
  }

  /**
   * One snapshot of the table's history. The counts come from the snapshot's Iceberg summary, which
   * omits a count of zero, so an absent count is 0.
   */
  @Value
  @Builder
  public static class Snapshot {

    long snapshotId;

    /** The snapshot this one was committed on top of; empty for the table's first snapshot. */
    @NonNull Optional<Long> parentId;

    /** When the snapshot was committed (Iceberg {@code timestamp-ms}). */
    @NonNull Instant committedAt;

    /** Iceberg operation, such as {@code append}, {@code delete}, {@code overwrite}. */
    @NonNull Optional<String> operation;

    long addedDataFiles;

    long deletedDataFiles;

    long addedRecords;

    long deletedRecords;

    long addedDeleteFiles;

    long removedDeleteFiles;
  }

  /** One branch or tag, with the history limits set on the ref itself. */
  @Value
  @Builder
  public static class SnapshotRef {

    @NonNull String name;

    /** The snapshot the ref points to. */
    long snapshotId;

    /** True for a branch, false for a tag. */
    boolean branch;

    /** Empty when the ref does not set it. */
    @NonNull Optional<Long> maxRefAgeMillis;

    /** Set on branches only; empty when the branch does not set it. */
    @NonNull Optional<Long> maxSnapshotAgeMillis;

    /** Set on branches only; empty when the branch does not set it. */
    @NonNull Optional<Integer> minSnapshotsToKeep;
  }
}
