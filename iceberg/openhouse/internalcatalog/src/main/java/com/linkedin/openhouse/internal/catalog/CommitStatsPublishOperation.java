package com.linkedin.openhouse.internal.catalog;

import static com.linkedin.openhouse.internal.catalog.mapper.HouseTableSerdeUtils.getCanonicalFieldName;

import com.linkedin.openhouse.optimizer.expiration.SnapshotExpirationAssessment;
import com.linkedin.openhouse.optimizer.expiration.TableSnapshots;
import java.time.Instant;
import java.util.Collections;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.stream.Collectors;
import lombok.extern.slf4j.Slf4j;
import org.apache.iceberg.DataOperations;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotRef;
import org.apache.iceberg.SnapshotSummary;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.catalog.TableIdentifier;

/**
 * Best-effort {@link PostCommitOperation} that turns each catalog change into {@link CommitStats}
 * and hands it to a pluggable {@link CommitStatsPublisher}.
 *
 * <p>Composition, not inheritance: the transport is the {@link CommitStatsPublisher} member, so a
 * deployment supplies only a publisher and tests can drive this operation with a stub. OSS
 * registers no instance (this class is not a Spring bean), so nothing runs in OSS/dev. A deployment
 * registers {@code new CommitStatsPublishOperation(publisher)} as a bean; {@link
 * PostCommitOperationRunner} then collects it and runs it within its bounded, async,
 * timeout-guarded envelope.
 *
 * <p><b>Enablement.</b> A commit is published only when both are true:
 *
 * <ul>
 *   <li><b>Global runner switch</b> {@code cluster.tables.postcommit.enabled} (owns the seam), and
 *   <li><b>Per-table opt-in</b> table property {@value #COMMIT_STATS_COLLECTION_ENABLED_PROP}{@code
 *       =true}. This is a plain user property (no reserved {@code openhouse.} prefix) so table
 *       owners can set it via {@code ALTER TABLE ... SET TBLPROPERTIES}; reserved {@code
 *       openhouse.} keys cannot be modified by users and would make the gate un-settable.
 * </ul>
 *
 * <p>A deployment whose optimizer runs snapshot expiration constructs this operation with {@code
 * publishAllTables}: snapshot expiration covers every table, so every commit is published whatever
 * the per-table property says.
 *
 * <p>A {@link CommitType#DROP} is published like any other change, as {@link CommitStats} with only
 * the table's identity. It is not gated by the per-table property: a drop has no metadata to read
 * the property from, the publisher must also clean up tables that opted out after publishing, and
 * the purge is idempotent, so it is a no-op for tables that never published.
 */
@Slf4j
public class CommitStatsPublishOperation implements PostCommitOperation {

  /**
   * User-settable table property that opts a table into per-commit stats collection. Deliberately
   * un-prefixed (not {@code openhouse.}) so it is not treated as a reserved/preserved key.
   */
  public static final String COMMIT_STATS_COLLECTION_ENABLED_PROP =
      "optimizer.commitStatsCollectionEnabled";

  private static final String OPERATION_NAME = "commit-stats-publish";

  private final CommitStatsPublisher publisher;

  private final boolean publishAllTables;

  /** @param publisher transport the stats are published with; never null */
  public CommitStatsPublishOperation(CommitStatsPublisher publisher) {
    this(publisher, false);
  }

  /**
   * @param publisher transport the stats are published with; never null
   * @param publishAllTables publish every table's commits, not only those of tables that set
   *     {@value #COMMIT_STATS_COLLECTION_ENABLED_PROP}
   */
  public CommitStatsPublishOperation(CommitStatsPublisher publisher, boolean publishAllTables) {
    this.publisher = Objects.requireNonNull(publisher, "publisher");
    this.publishAllTables = publishAllTables;
  }

  @Override
  public String getName() {
    return OPERATION_NAME;
  }

  @Override
  public void execute(PostCommitContext context) throws Exception {
    if (context.getCommitType() != CommitType.DROP
        && !publishAllTables
        && !isCollectionEnabled(context.getCommittedMetadata())) {
      return;
    }
    Optional<CommitStats> stats = toCommitStats(context);
    if (stats.isPresent()) {
      publisher.publish(stats.get());
    }
  }

  private static boolean isCollectionEnabled(TableMetadata committedMetadata) {
    return committedMetadata != null
        && Boolean.parseBoolean(
            committedMetadata
                .properties()
                .getOrDefault(COMMIT_STATS_COLLECTION_ENABLED_PROP, "false"));
  }

  /**
   * Build the {@link CommitStats} for a post-commit event. Returns empty when there is nothing to
   * key on (no stable table UUID). A {@link CommitType#DROP} yields identity only; any other type
   * is extracted from the committed metadata (see {@link #fromCommit}).
   */
  static Optional<CommitStats> toCommitStats(PostCommitContext context) {
    if (context.getCommitType() == CommitType.DROP) {
      String tableUuid = context.getTableUuid();
      if (tableUuid == null || tableUuid.isEmpty()) {
        return Optional.empty();
      }
      TableIdentifier tableIdentifier = context.getTableIdentifier();
      return Optional.of(
          CommitStats.builder()
              .tableUuid(tableUuid)
              .commitType(CommitType.DROP)
              .databaseName(tableIdentifier.namespace().toString())
              .tableName(tableIdentifier.name())
              .build());
    }
    return fromCommit(
        context.getTableIdentifier(), context.getCommittedMetadata(), context.getCommitType());
  }

  /**
   * Extract {@link CommitStats} from a successful Iceberg commit. Returns empty when the table has
   * no stable UUID (nothing to key on). Current-state totals and the per-commit {@link
   * CommitStats.Delta} are populated from the current snapshot summary when present; for a commit
   * with no new snapshot (metadata-only) they are left null, so the publish is properties-only and
   * reports the same current state as the prior commit.
   *
   * <p>The database/table name is read from the committed {@code openhouse.databaseId} / {@code
   * openhouse.tableId} properties rather than {@code tableIdentifier}, which on a rename still
   * holds the <i>old</i> name — the committed properties always carry the new one. The identifier
   * is only a fallback for the rare commit that omits those properties.
   */
  static Optional<CommitStats> fromCommit(
      TableIdentifier tableIdentifier, TableMetadata committedMetadata, CommitType commitType) {
    if (committedMetadata == null) {
      return Optional.empty();
    }
    Map<String, String> properties = committedMetadata.properties();
    String tableUuid = properties.get(getCanonicalFieldName("tableUUID"));
    if (tableUuid == null || tableUuid.isEmpty()) {
      log.debug(
          "Skipping stats extraction for {}: no {} property present",
          tableIdentifier,
          getCanonicalFieldName("tableUUID"));
      return Optional.empty();
    }

    CommitStats.CommitStatsBuilder builder =
        CommitStats.builder()
            .tableUuid(tableUuid)
            .commitType(commitType)
            .databaseName(
                firstNonBlank(
                    properties.get(getCanonicalFieldName("databaseId")),
                    tableIdentifier.namespace().toString()))
            .tableName(
                firstNonBlank(
                    properties.get(getCanonicalFieldName("tableId")), tableIdentifier.name()))
            .tableLocation(committedMetadata.location())
            .tableVersion(properties.get(getCanonicalFieldName("tableVersion")))
            .tableProperties(Collections.unmodifiableMap(properties))
            .snapshotExpiration(
                SnapshotExpirationAssessment.assess(
                    tableSnapshots(committedMetadata),
                    Instant.ofEpochMilli(committedMetadata.lastUpdatedMillis())));

    Snapshot currentSnapshot = committedMetadata.currentSnapshot();
    if (currentSnapshot != null) {
      Map<String, String> summary =
          currentSnapshot.summary() == null ? Collections.emptyMap() : currentSnapshot.summary();
      builder
          .numCurrentFiles(parseLong(summary.get(SnapshotSummary.TOTAL_DATA_FILES_PROP)))
          .tableSizeBytes(parseLong(summary.get(SnapshotSummary.TOTAL_FILE_SIZE_PROP)))
          .delta(
              CommitStats.Delta.builder()
                  .numFilesAdded(parseLong(summary.get(SnapshotSummary.ADDED_FILES_PROP)))
                  .numFilesDeleted(parseLong(summary.get(SnapshotSummary.DELETED_FILES_PROP)))
                  .addedSizeBytes(parseLong(summary.get(SnapshotSummary.ADDED_FILE_SIZE_PROP)))
                  .deletedSizeBytes(parseLong(summary.get(SnapshotSummary.REMOVED_FILE_SIZE_PROP)))
                  .build());
    }
    return Optional.of(builder.build());
  }

  /**
   * The committed metadata's snapshots, branches, tags and properties, as the assessment reads
   * them.
   */
  static TableSnapshots tableSnapshots(TableMetadata metadata) {
    return TableSnapshots.builder()
        .metadataUpdatedAt(Instant.ofEpochMilli(metadata.lastUpdatedMillis()))
        .snapshots(
            metadata.snapshots().stream()
                .map(
                    snapshot ->
                        TableSnapshots.Snapshot.builder()
                            .snapshotId(snapshot.snapshotId())
                            .parentSnapshotId(snapshot.parentId())
                            .createdAt(Instant.ofEpochMilli(snapshot.timestampMillis()))
                            .removedData(removedData(snapshot))
                            .build())
                .collect(Collectors.toList()))
        .references(
            metadata.refs().entrySet().stream()
                .map(reference -> reference(reference.getKey(), reference.getValue()))
                .collect(Collectors.toList()))
        .properties(metadata.properties())
        .build();
  }

  private static TableSnapshots.Reference reference(String name, SnapshotRef reference) {
    return TableSnapshots.Reference.builder()
        .name(name)
        .snapshotId(reference.snapshotId())
        .branch(reference.isBranch())
        .maxRefAgeMillis(reference.maxRefAgeMs())
        .minSnapshotsToKeep(reference.minSnapshotsToKeep())
        .build();
  }

  /** A delete, or any commit that removed data files or rows. */
  private static boolean removedData(Snapshot snapshot) {
    Map<String, String> summary =
        snapshot.summary() == null ? Collections.emptyMap() : snapshot.summary();
    return DataOperations.DELETE.equals(snapshot.operation())
        || Optional.ofNullable(parseLong(summary.get(SnapshotSummary.DELETED_FILES_PROP)))
            .filter(deletedFiles -> deletedFiles > 0)
            .isPresent()
        || Optional.ofNullable(parseLong(summary.get(SnapshotSummary.DELETED_RECORDS_PROP)))
            .filter(deletedRecords -> deletedRecords > 0)
            .isPresent();
  }

  /** Parse a summary value to Long, tolerating null/malformed values (returns null). */
  private static Long parseLong(String value) {
    if (value == null) {
      return null;
    }
    try {
      return Long.parseLong(value.trim());
    } catch (NumberFormatException e) {
      return null;
    }
  }

  /** Return {@code value} if it is non-null and non-blank, otherwise {@code fallback}. */
  private static String firstNonBlank(String value, String fallback) {
    return (value == null || value.trim().isEmpty()) ? fallback : value;
  }
}
