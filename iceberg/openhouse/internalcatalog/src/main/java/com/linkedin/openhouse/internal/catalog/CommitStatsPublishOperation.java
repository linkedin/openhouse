package com.linkedin.openhouse.internal.catalog;

import static com.linkedin.openhouse.internal.catalog.mapper.HouseTableSerdeUtils.getCanonicalFieldName;

import java.time.Instant;
import java.util.Collections;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import lombok.extern.slf4j.Slf4j;
import org.apache.iceberg.Snapshot;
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
 * <p><b>Enablement.</b> A commit is published only when the global runner switch {@code
 * cluster.tables.postcommit.enabled} (owns the seam) is on, and the table is enabled. Table
 * configuration shades database configuration:
 *
 * <ul>
 *   <li><b>Table property</b> {@value #COMMIT_STATS_COLLECTION_ENABLED_PROP}. When the table sets
 *       it, its value decides: {@code true} publishes and any other value does not. This is a plain
 *       user property (no reserved {@code openhouse.} prefix) so table owners can set it via {@code
 *       ALTER TABLE ... SET TBLPROPERTIES}; reserved {@code openhouse.} keys cannot be modified by
 *       users and would make the gate un-settable.
 *   <li><b>Published database</b>: a table that leaves the property unset is published when the
 *       deployment constructs this operation with the table's database, or with {@value
 *       #ALL_DATABASES} for every database. The table's database is the committed {@code
 *       openhouse.databaseId}, so a rename is checked against the database the table moves to.
 * </ul>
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

  /** Entry in the published databases that stands for every database. */
  public static final String ALL_DATABASES = "*";

  private static final String OPERATION_NAME = "commit-stats-publish";

  private final CommitStatsPublisher publisher;

  /**
   * Lower-cased database names whose tables are published unless they set {@value
   * #COMMIT_STATS_COLLECTION_ENABLED_PROP}, or {@value #ALL_DATABASES}.
   */
  private final Set<String> publishedDatabases;

  /** @param publisher transport the stats are published with; never null */
  public CommitStatsPublishOperation(CommitStatsPublisher publisher) {
    this(publisher, Collections.emptySet());
  }

  /**
   * @param publisher transport the stats are published with; never null
   * @param publishedDatabases databases whose tables are published when they leave {@value
   *     #COMMIT_STATS_COLLECTION_ENABLED_PROP} unset, compared without case, or {@value
   *     #ALL_DATABASES} for every database. A table that sets the property is published only when
   *     it is {@code true}, in any database.
   */
  public CommitStatsPublishOperation(
      CommitStatsPublisher publisher, Set<String> publishedDatabases) {
    this.publisher = Objects.requireNonNull(publisher, "publisher");
    this.publishedDatabases =
        publishedDatabases.stream()
            .map(database -> database.toLowerCase(Locale.ROOT))
            .collect(Collectors.toSet());
  }

  @Override
  public String getName() {
    return OPERATION_NAME;
  }

  @Override
  public void execute(PostCommitContext context) throws Exception {
    if (context.getCommitType() != CommitType.DROP
        && !isPublished(context.getTableIdentifier(), context.getCommittedMetadata())) {
      return;
    }
    Optional<CommitStats> stats = toCommitStats(context);
    if (stats.isPresent()) {
      publisher.publish(stats.get());
    }
  }

  /**
   * The table's {@value #COMMIT_STATS_COLLECTION_ENABLED_PROP} decides when it is set; a table that
   * leaves it unset is published when its database is published.
   */
  private boolean isPublished(TableIdentifier tableIdentifier, TableMetadata committedMetadata) {
    return Optional.ofNullable(committedMetadata)
        .map(TableMetadata::properties)
        .map(
            properties ->
                Optional.ofNullable(properties.get(COMMIT_STATS_COLLECTION_ENABLED_PROP))
                    .map(Boolean::parseBoolean)
                    .orElseGet(
                        () -> isDatabasePublished(databaseName(tableIdentifier, properties))))
        .orElse(false);
  }

  private boolean isDatabasePublished(String databaseName) {
    return publishedDatabases.contains(ALL_DATABASES)
        || publishedDatabases.contains(databaseName.toLowerCase(Locale.ROOT));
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
   * with no new snapshot (metadata-only) they are left null, so the publish reports the same
   * current state as the prior commit. Every commit carries the committed metadata's snapshots,
   * branches and tags.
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
            .databaseName(databaseName(tableIdentifier, properties))
            .tableName(
                firstNonBlank(
                    properties.get(getCanonicalFieldName("tableId")), tableIdentifier.name()))
            .tableLocation(committedMetadata.location())
            .tableVersion(properties.get(getCanonicalFieldName("tableVersion")))
            .tableProperties(Collections.unmodifiableMap(properties))
            .snapshots(
                committedMetadata.snapshots().stream()
                    .map(
                        snapshot -> {
                          Map<String, String> summary =
                              Optional.ofNullable(snapshot.summary())
                                  .orElse(Collections.emptyMap());
                          return CommitStats.Snapshot.builder()
                              .snapshotId(snapshot.snapshotId())
                              .parentId(Optional.ofNullable(snapshot.parentId()))
                              .committedAt(Instant.ofEpochMilli(snapshot.timestampMillis()))
                              .operation(Optional.ofNullable(snapshot.operation()))
                              .addedDataFiles(
                                  summaryCount(summary, SnapshotSummary.ADDED_FILES_PROP))
                              .deletedDataFiles(
                                  summaryCount(summary, SnapshotSummary.DELETED_FILES_PROP))
                              .addedRecords(
                                  summaryCount(summary, SnapshotSummary.ADDED_RECORDS_PROP))
                              .deletedRecords(
                                  summaryCount(summary, SnapshotSummary.DELETED_RECORDS_PROP))
                              .addedDeleteFiles(
                                  summaryCount(summary, SnapshotSummary.ADDED_DELETE_FILES_PROP))
                              .removedDeleteFiles(
                                  summaryCount(summary, SnapshotSummary.REMOVED_DELETE_FILES_PROP))
                              .build();
                        })
                    .collect(Collectors.toList()))
            .refs(
                committedMetadata.refs().entrySet().stream()
                    .sorted(Map.Entry.comparingByKey())
                    .map(
                        entry ->
                            CommitStats.SnapshotRef.builder()
                                .name(entry.getKey())
                                .snapshotId(entry.getValue().snapshotId())
                                .branch(entry.getValue().isBranch())
                                .maxRefAgeMillis(
                                    Optional.ofNullable(entry.getValue().maxRefAgeMs()))
                                .maxSnapshotAgeMillis(
                                    Optional.ofNullable(entry.getValue().maxSnapshotAgeMs()))
                                .minSnapshotsToKeep(
                                    Optional.ofNullable(entry.getValue().minSnapshotsToKeep()))
                                .build())
                    .collect(Collectors.toList()));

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
   * A count from a snapshot summary. Iceberg omits a count of zero, so an absent count is 0; a
   * malformed one is also 0, as {@link #parseLong} tolerates it.
   */
  private static long summaryCount(Map<String, String> summary, String key) {
    return Optional.ofNullable(parseLong(summary.get(key))).orElse(0L);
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

  /** The committed {@code openhouse.databaseId}, or the identifier's namespace without it. */
  private static String databaseName(
      TableIdentifier tableIdentifier, Map<String, String> properties) {
    return firstNonBlank(
        properties.get(getCanonicalFieldName("databaseId")),
        tableIdentifier.namespace().toString());
  }

  /** Return {@code value} if it is non-null and non-blank, otherwise {@code fallback}. */
  private static String firstNonBlank(String value, String fallback) {
    return (value == null || value.trim().isEmpty()) ? fallback : value;
  }
}
