package com.linkedin.openhouse.optimizer.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import java.time.Instant;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import lombok.NonNull;
import lombok.Value;

/**
 * Self-describing per-table stats record. Carries the table's identity and metadata alongside the
 * snapshot + delta payload so consumers don't need an outer wrapper to know which table the stats
 * belong to.
 *
 * <p>Identity ({@link #tableUuid}, {@link #databaseName}, {@link #tableName}), metadata ({@link
 * #tableProperties}, {@link #updatedAt}) and the table's {@link #snapshots} and {@link #refs} are
 * populated when read from a current-state row. When this record is built from a per-commit history
 * row, {@link #delta} is populated, {@link #tableProperties} / {@link #updatedAt} are typically
 * {@code null}, and {@link #snapshots} and {@link #refs} are empty.
 */
@Data
@Builder(toBuilder = true)
@NoArgsConstructor
@AllArgsConstructor
@JsonIgnoreProperties(ignoreUnknown = true)
public class TableStatsDto {

  /** Stable table identity from the Tables Service. Survives renames; rotates on drop+recreate. */
  private String tableUuid;

  /** Database the table lives in. */
  private String databaseName;

  /** Iceberg table name (the human-readable identifier, not the UUID). */
  private String tableName;

  /** Current table-property map (e.g. maintenance opt-in flags). Never null. */
  @Builder.Default private Map<String, String> tableProperties = Collections.emptyMap();

  /** Snapshot fields — overwritten on every upsert. */
  private SnapshotMetrics snapshot;

  /** Delta fields — accumulated across commit events. Null when read from a current-state row. */
  private CommitDelta delta;

  /** When the current snapshot was last written. Stamped server-side on every upsert. */
  private Instant updatedAt;

  /**
   * Every snapshot the table's metadata retains, as of the newest upsert. Never null; empty for a
   * row stored without snapshots.
   */
  @Builder.Default @NonNull private List<Snapshot> snapshots = Collections.emptyList();

  /**
   * Every branch and tag of the table, as of the newest upsert. Never null; empty for a row stored
   * without refs.
   */
  @Builder.Default @NonNull private List<SnapshotRef> refs = Collections.emptyList();

  /**
   * Project to the current-state {@code table_stats} row: snapshot metrics, snapshots and refs.
   * Deltas live on history.
   */
  public com.linkedin.openhouse.optimizer.db.TableStatsRow toRow() {
    return com.linkedin.openhouse.optimizer.db.TableStatsRow.builder()
        .tableUuid(tableUuid)
        .databaseName(databaseName)
        .tableName(tableName)
        .snapshot(snapshot == null ? null : snapshot.toDb())
        .tableProperties(tableProperties != null ? tableProperties : Collections.emptyMap())
        .snapshots(snapshots.stream().map(Snapshot::toDb).collect(Collectors.toList()))
        .refs(refs.stream().map(SnapshotRef::toDb).collect(Collectors.toList()))
        .updatedAt(updatedAt)
        .build();
  }

  /**
   * Build a {@link TableStatsDto} from a current-state DB row. {@link #delta} is left {@code null}.
   */
  public static TableStatsDto fromRow(com.linkedin.openhouse.optimizer.db.TableStatsRow row) {
    if (row == null) {
      return null;
    }
    return TableStatsDto.builder()
        .tableUuid(row.getTableUuid())
        .databaseName(row.getDatabaseName())
        .tableName(row.getTableName())
        .tableProperties(
            row.getTableProperties() != null ? row.getTableProperties() : Collections.emptyMap())
        .snapshot(SnapshotMetrics.fromDb(row.getSnapshot()))
        .snapshots(
            Optional.ofNullable(row.getSnapshots()).orElse(Collections.emptyList()).stream()
                .map(Snapshot::fromDb)
                .collect(Collectors.toList()))
        .refs(
            Optional.ofNullable(row.getRefs()).orElse(Collections.emptyList()).stream()
                .map(SnapshotRef::fromDb)
                .collect(Collectors.toList()))
        .updatedAt(row.getUpdatedAt())
        .build();
  }

  /** Project to the DB-layer {@link com.linkedin.openhouse.optimizer.db.SnapshotMetrics} object. */
  public com.linkedin.openhouse.optimizer.db.SnapshotMetrics toSnapshotRow() {
    return snapshot == null ? null : snapshot.toDb();
  }

  /**
   * Project to the DB-layer {@link com.linkedin.openhouse.optimizer.db.CommitDeltaMetrics} object.
   */
  public com.linkedin.openhouse.optimizer.db.CommitDeltaMetrics toDeltaRow() {
    return delta == null ? null : delta.toDb();
  }

  /** Join the two DB-side columns back into a single internal-model {@link TableStatsDto}. */
  public static TableStatsDto fromRows(
      com.linkedin.openhouse.optimizer.db.SnapshotMetrics dbSnapshot,
      com.linkedin.openhouse.optimizer.db.CommitDeltaMetrics dbDelta) {
    if (dbSnapshot == null && dbDelta == null) {
      return null;
    }
    return TableStatsDto.builder()
        .snapshot(SnapshotMetrics.fromDb(dbSnapshot))
        .delta(CommitDelta.fromDb(dbDelta))
        .build();
  }

  /** Point-in-time metadata read from Iceberg at scan time. */
  @Data
  @Builder(toBuilder = true)
  @NoArgsConstructor
  @AllArgsConstructor
  @JsonIgnoreProperties(ignoreUnknown = true)
  public static class SnapshotMetrics {

    /** Iceberg metadata version pointer for this snapshot. */
    private String tableVersion;

    /** Filesystem path (or URI) of the table's storage root. */
    private String tableLocation;

    /** Total on-disk size of the table at this snapshot, in bytes. */
    private Long tableSizeBytes;

    /** Total number of data files as of the latest snapshot — used for bin-packing. */
    private Long numCurrentFiles;

    /** Convert to the DB-layer counterpart. */
    public com.linkedin.openhouse.optimizer.db.SnapshotMetrics toDb() {
      return com.linkedin.openhouse.optimizer.db.SnapshotMetrics.builder()
          .tableVersion(tableVersion)
          .tableLocation(tableLocation)
          .tableSizeBytes(tableSizeBytes)
          .numCurrentFiles(numCurrentFiles)
          .build();
    }

    /** Build the internal-model inner object from the DB-layer counterpart. */
    public static SnapshotMetrics fromDb(com.linkedin.openhouse.optimizer.db.SnapshotMetrics v) {
      if (v == null) {
        return null;
      }
      return SnapshotMetrics.builder()
          .tableVersion(v.getTableVersion())
          .tableLocation(v.getTableLocation())
          .tableSizeBytes(v.getTableSizeBytes())
          .numCurrentFiles(v.getNumCurrentFiles())
          .build();
    }
  }

  /** Per-commit incremental counters; accumulated across all recorded commit events. */
  @Data
  @Builder(toBuilder = true)
  @NoArgsConstructor
  @AllArgsConstructor
  @JsonIgnoreProperties(ignoreUnknown = true)
  public static class CommitDelta {

    /** Number of data files this commit added to the table. */
    private Long numFilesAdded;

    /** Number of data files this commit removed from the table. */
    private Long numFilesDeleted;

    /** Total bytes added by this commit. */
    private Long addedSizeBytes;

    /** Total bytes removed by this commit. */
    private Long deletedSizeBytes;

    /** Convert to the DB-layer counterpart. */
    public com.linkedin.openhouse.optimizer.db.CommitDeltaMetrics toDb() {
      return com.linkedin.openhouse.optimizer.db.CommitDeltaMetrics.builder()
          .numFilesAdded(numFilesAdded)
          .numFilesDeleted(numFilesDeleted)
          .addedSizeBytes(addedSizeBytes)
          .deletedSizeBytes(deletedSizeBytes)
          .build();
    }

    /** Build the internal-model inner object from the DB-layer counterpart. */
    public static CommitDelta fromDb(com.linkedin.openhouse.optimizer.db.CommitDeltaMetrics v) {
      if (v == null) {
        return null;
      }
      return CommitDelta.builder()
          .numFilesAdded(v.getNumFilesAdded())
          .numFilesDeleted(v.getNumFilesDeleted())
          .addedSizeBytes(v.getAddedSizeBytes())
          .deletedSizeBytes(v.getDeletedSizeBytes())
          .build();
    }
  }

  /**
   * One snapshot of the table's history. The counts come from the snapshot's Iceberg summary; an
   * absent count is 0.
   */
  @Value
  @Builder
  public static class Snapshot {

    long snapshotId;

    /** The snapshot this one was committed on top of; empty for the table's first snapshot. */
    @NonNull Optional<Long> parentId;

    /** When the snapshot was committed. */
    @NonNull Instant committedAt;

    /** Iceberg operation, such as {@code append}, {@code delete}, {@code overwrite}. */
    @NonNull Optional<String> operation;

    long addedDataFiles;

    long deletedDataFiles;

    long addedRecords;

    long deletedRecords;

    long addedDeleteFiles;

    long removedDeleteFiles;

    /** Convert to the DB-layer counterpart. */
    public com.linkedin.openhouse.optimizer.db.Snapshot toDb() {
      return com.linkedin.openhouse.optimizer.db.Snapshot.builder()
          .snapshotId(snapshotId)
          .parentId(parentId.orElse(null))
          .committedAtMillis(committedAt.toEpochMilli())
          .operation(operation.orElse(null))
          .addedDataFiles(addedDataFiles)
          .deletedDataFiles(deletedDataFiles)
          .addedRecords(addedRecords)
          .deletedRecords(deletedRecords)
          .addedDeleteFiles(addedDeleteFiles)
          .removedDeleteFiles(removedDeleteFiles)
          .build();
    }

    /** Build the internal-model object from the DB-layer counterpart. */
    public static Snapshot fromDb(com.linkedin.openhouse.optimizer.db.Snapshot v) {
      return Snapshot.builder()
          .snapshotId(v.getSnapshotId())
          .parentId(Optional.ofNullable(v.getParentId()))
          .committedAt(Instant.ofEpochMilli(v.getCommittedAtMillis()))
          .operation(Optional.ofNullable(v.getOperation()))
          .addedDataFiles(v.getAddedDataFiles())
          .deletedDataFiles(v.getDeletedDataFiles())
          .addedRecords(v.getAddedRecords())
          .deletedRecords(v.getDeletedRecords())
          .addedDeleteFiles(v.getAddedDeleteFiles())
          .removedDeleteFiles(v.getRemovedDeleteFiles())
          .build();
    }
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

    /** Convert to the DB-layer counterpart. */
    public com.linkedin.openhouse.optimizer.db.SnapshotRef toDb() {
      return com.linkedin.openhouse.optimizer.db.SnapshotRef.builder()
          .name(name)
          .snapshotId(snapshotId)
          .branch(branch)
          .maxRefAgeMillis(maxRefAgeMillis.orElse(null))
          .maxSnapshotAgeMillis(maxSnapshotAgeMillis.orElse(null))
          .minSnapshotsToKeep(minSnapshotsToKeep.orElse(null))
          .build();
    }

    /** Build the internal-model object from the DB-layer counterpart. */
    public static SnapshotRef fromDb(com.linkedin.openhouse.optimizer.db.SnapshotRef v) {
      return SnapshotRef.builder()
          .name(v.getName())
          .snapshotId(v.getSnapshotId())
          .branch(v.isBranch())
          .maxRefAgeMillis(Optional.ofNullable(v.getMaxRefAgeMillis()))
          .maxSnapshotAgeMillis(Optional.ofNullable(v.getMaxSnapshotAgeMillis()))
          .minSnapshotsToKeep(Optional.ofNullable(v.getMinSnapshotsToKeep()))
          .build();
    }
  }
}
