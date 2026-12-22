package com.linkedin.openhouse.internal.catalog;

import static com.linkedin.openhouse.internal.catalog.mapper.HouseTableSerdeUtils.getCanonicalFieldName;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.apache.iceberg.DataOperations;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotRef;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.catalog.TableIdentifier;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class CommitStatsPublishOperationTest {

  private static final TableIdentifier TABLE = TableIdentifier.of("db", "tbl");

  private final List<CommitStats> published = new ArrayList<>();
  private final CommitStatsPublishOperation op = new CommitStatsPublishOperation(published::add);

  private static TableMetadata metadataWith(Map<String, String> properties) {
    TableMetadata md = mock(TableMetadata.class);
    when(md.properties()).thenReturn(properties);
    when(md.location()).thenReturn("s3://bucket/db/tbl");
    when(md.currentSnapshot()).thenReturn(null); // properties-only commit
    return md;
  }

  private static Map<String, String> propsWith(String tableUuid, String enabled) {
    Map<String, String> props = new HashMap<>();
    if (tableUuid != null) {
      props.put(getCanonicalFieldName("tableUUID"), tableUuid);
    }
    if (enabled != null) {
      props.put(CommitStatsPublishOperation.COMMIT_STATS_COLLECTION_ENABLED_PROP, enabled);
    }
    return props;
  }

  @Test
  void testPublishesWhenTablePropertyEnabledAndUuidPresent() throws Exception {
    op.execute(
        new PostCommitContext(
            TABLE,
            metadataWith(propsWith("uuid-123", "true")),
            CommitType.DATA_UPDATE,
            "uuid-123"));

    Assertions.assertEquals(1, published.size());
    CommitStats stats = published.get(0);
    Assertions.assertEquals("uuid-123", stats.getTableUuid());
    Assertions.assertEquals("db", stats.getDatabaseName());
    Assertions.assertEquals("tbl", stats.getTableName());
    Assertions.assertEquals(CommitType.DATA_UPDATE, stats.getCommitType());
  }

  @Test
  void testDoesNotPublishWhenTablePropertyAbsentOrFalse() throws Exception {
    op.execute(
        new PostCommitContext(
            TABLE, metadataWith(propsWith("uuid-123", null)), CommitType.DATA_UPDATE, "uuid-123"));
    op.execute(
        new PostCommitContext(
            TABLE,
            metadataWith(propsWith("uuid-123", "false")),
            CommitType.DATA_UPDATE,
            "uuid-123"));

    Assertions.assertTrue(published.isEmpty());
  }

  @Test
  void testDoesNotPublishWhenNoTableUuidEvenIfEnabled() throws Exception {
    op.execute(
        new PostCommitContext(
            TABLE, metadataWith(propsWith(null, "true")), CommitType.DATA_UPDATE, null));

    Assertions.assertTrue(published.isEmpty());
  }

  @Test
  void testDropIsPublishedAsSameEventWithDropTypeAndNoPropertyGate() throws Exception {
    // A drop has no metadata, so no stats and no per-table property to read. It goes through the
    // same publish call, as identity-only stats typed DROP, so the publisher can purge by UUID.
    op.execute(new PostCommitContext(TABLE, null, CommitType.DROP, "uuid-123"));

    Assertions.assertEquals(1, published.size());
    CommitStats stats = published.get(0);
    Assertions.assertEquals(CommitType.DROP, stats.getCommitType());
    Assertions.assertEquals("uuid-123", stats.getTableUuid());
    Assertions.assertEquals("db", stats.getDatabaseName());
    Assertions.assertEquals("tbl", stats.getTableName());
    Assertions.assertNull(stats.getDelta());
    Assertions.assertNull(stats.getTableProperties());
    Assertions.assertEquals(List.of(), stats.getSnapshots());
    Assertions.assertEquals(List.of(), stats.getRefs());
  }

  @Test
  void testDropWithoutTableUuidIsIgnored() throws Exception {
    op.execute(new PostCommitContext(TABLE, null, CommitType.DROP, null));

    Assertions.assertTrue(published.isEmpty());
  }

  @Test
  void testListedDatabasePublishesWithoutTheTableProperty() throws Exception {
    List<CommitStats> publishedForListedDatabase = new ArrayList<>();
    new CommitStatsPublishOperation(publishedForListedDatabase::add, Collections.singleton("db"))
        .execute(
            new PostCommitContext(
                TABLE,
                metadataWith(propsWith("uuid-123", null)),
                CommitType.METADATA_UPDATE,
                "uuid-123"));

    Assertions.assertEquals(1, publishedForListedDatabase.size());
  }

  @Test
  void testListedDatabaseMatchesTheNamespaceWithoutCase() throws Exception {
    List<CommitStats> publishedForListedDatabase = new ArrayList<>();
    new CommitStatsPublishOperation(publishedForListedDatabase::add, Collections.singleton("Db"))
        .execute(
            new PostCommitContext(
                TableIdentifier.of("dB", "tbl"),
                metadataWith(propsWith("uuid-123", null)),
                CommitType.METADATA_UPDATE,
                "uuid-123"));

    Assertions.assertEquals(1, publishedForListedDatabase.size());
  }

  @Test
  void testUnlistedDatabaseNeedsTheTableProperty() throws Exception {
    List<CommitStats> publishedForOtherDatabase = new ArrayList<>();
    new CommitStatsPublishOperation(
            publishedForOtherDatabase::add, Collections.singleton("other_db"))
        .execute(
            new PostCommitContext(
                TABLE,
                metadataWith(propsWith("uuid-123", null)),
                CommitType.METADATA_UPDATE,
                "uuid-123"));

    Assertions.assertTrue(publishedForOtherDatabase.isEmpty());
  }

  @Test
  void testAllDatabasesEntryPublishesWithoutTheTableProperty() throws Exception {
    List<CommitStats> publishedForAllDatabases = new ArrayList<>();
    new CommitStatsPublishOperation(publishedForAllDatabases::add, Collections.singleton("*"))
        .execute(
            new PostCommitContext(
                TABLE,
                metadataWith(propsWith("uuid-123", null)),
                CommitType.METADATA_UPDATE,
                "uuid-123"));

    Assertions.assertEquals(1, publishedForAllDatabases.size());
  }

  @Test
  void testTablePropertySetToFalseInListedDatabaseIsNotPublished() throws Exception {
    List<CommitStats> publishedForListedDatabase = new ArrayList<>();
    new CommitStatsPublishOperation(publishedForListedDatabase::add, Collections.singleton("db"))
        .execute(
            new PostCommitContext(
                TABLE,
                metadataWith(propsWith("uuid-123", "false")),
                CommitType.DATA_UPDATE,
                "uuid-123"));

    Assertions.assertTrue(publishedForListedDatabase.isEmpty());
  }

  @Test
  void testRenameIntoListedDatabaseIsPublishedUnderTheNewDatabase() throws Exception {
    List<CommitStats> publishedForListedDatabase = new ArrayList<>();
    new CommitStatsPublishOperation(
            publishedForListedDatabase::add, Collections.singleton("listed_db"))
        .execute(
            new PostCommitContext(
                TableIdentifier.of("unlisted_db", "tbl"),
                metadataWith(
                    Map.of(
                        getCanonicalFieldName("tableUUID"), "uuid-123",
                        getCanonicalFieldName("databaseId"), "listed_db")),
                CommitType.CATALOG_UPDATE,
                "uuid-123"));

    Assertions.assertEquals(1, publishedForListedDatabase.size());
    Assertions.assertEquals("listed_db", publishedForListedDatabase.get(0).getDatabaseName());
  }

  @Test
  void testRenameOutOfListedDatabaseNeedsTheTableProperty() throws Exception {
    List<CommitStats> publishedForListedDatabase = new ArrayList<>();
    new CommitStatsPublishOperation(
            publishedForListedDatabase::add, Collections.singleton("listed_db"))
        .execute(
            new PostCommitContext(
                TableIdentifier.of("listed_db", "tbl"),
                metadataWith(
                    Map.of(
                        getCanonicalFieldName("tableUUID"), "uuid-123",
                        getCanonicalFieldName("databaseId"), "unlisted_db")),
                CommitType.CATALOG_UPDATE,
                "uuid-123"));

    Assertions.assertTrue(publishedForListedDatabase.isEmpty());
  }

  @Test
  void testPublishesEverySnapshotWithItsCountsAndEveryRefWithItsLimits() throws Exception {
    TableMetadata md = metadataWith(propsWith("uuid-123", "true"));
    Snapshot append = mock(Snapshot.class);
    when(append.snapshotId()).thenReturn(1L);
    when(append.parentId()).thenReturn(null);
    when(append.timestampMillis()).thenReturn(Instant.parse("2026-12-20T12:00:00Z").toEpochMilli());
    when(append.operation()).thenReturn(DataOperations.APPEND);
    when(append.summary()).thenReturn(Map.of("added-data-files", "2", "added-records", "100"));
    Snapshot positionDelete = mock(Snapshot.class);
    when(positionDelete.snapshotId()).thenReturn(2L);
    when(positionDelete.parentId()).thenReturn(1L);
    when(positionDelete.timestampMillis())
        .thenReturn(Instant.parse("2026-12-21T12:00:00Z").toEpochMilli());
    when(positionDelete.operation()).thenReturn(DataOperations.DELETE);
    when(positionDelete.summary()).thenReturn(Map.of("added-delete-files", "1"));
    Snapshot compaction = mock(Snapshot.class);
    when(compaction.snapshotId()).thenReturn(3L);
    when(compaction.parentId()).thenReturn(2L);
    when(compaction.timestampMillis())
        .thenReturn(Instant.parse("2026-12-22T12:00:00Z").toEpochMilli());
    when(compaction.operation()).thenReturn(DataOperations.REPLACE);
    when(compaction.summary())
        .thenReturn(
            Map.of(
                "added-data-files", "1",
                "deleted-data-files", "2",
                "added-records", "99",
                "deleted-records", "100",
                "removed-delete-files", "1"));
    when(md.snapshots()).thenReturn(List.of(append, positionDelete, compaction));
    Map<String, SnapshotRef> refs = new LinkedHashMap<>();
    refs.put(
        "main",
        SnapshotRef.branchBuilder(3L)
            .maxSnapshotAgeMs(Duration.ofDays(3).toMillis())
            .minSnapshotsToKeep(2)
            .build());
    refs.put(
        "audit", SnapshotRef.tagBuilder(1L).maxRefAgeMs(Duration.ofDays(7).toMillis()).build());
    when(md.refs()).thenReturn(refs);

    op.execute(new PostCommitContext(TABLE, md, CommitType.DATA_UPDATE, "uuid-123"));

    CommitStats stats = published.get(0);
    Assertions.assertEquals(
        List.of(
            CommitStats.Snapshot.builder()
                .snapshotId(1L)
                .parentId(Optional.empty())
                .committedAt(Instant.parse("2026-12-20T12:00:00Z"))
                .operation(Optional.of("append"))
                .addedDataFiles(2L)
                .deletedDataFiles(0L)
                .addedRecords(100L)
                .deletedRecords(0L)
                .addedDeleteFiles(0L)
                .removedDeleteFiles(0L)
                .build(),
            CommitStats.Snapshot.builder()
                .snapshotId(2L)
                .parentId(Optional.of(1L))
                .committedAt(Instant.parse("2026-12-21T12:00:00Z"))
                .operation(Optional.of("delete"))
                .addedDataFiles(0L)
                .deletedDataFiles(0L)
                .addedRecords(0L)
                .deletedRecords(0L)
                .addedDeleteFiles(1L)
                .removedDeleteFiles(0L)
                .build(),
            CommitStats.Snapshot.builder()
                .snapshotId(3L)
                .parentId(Optional.of(2L))
                .committedAt(Instant.parse("2026-12-22T12:00:00Z"))
                .operation(Optional.of("replace"))
                .addedDataFiles(1L)
                .deletedDataFiles(2L)
                .addedRecords(99L)
                .deletedRecords(100L)
                .addedDeleteFiles(0L)
                .removedDeleteFiles(1L)
                .build()),
        stats.getSnapshots());
    Assertions.assertEquals(
        List.of(
            CommitStats.SnapshotRef.builder()
                .name("audit")
                .snapshotId(1L)
                .branch(false)
                .maxRefAgeMillis(Optional.of(Duration.ofDays(7).toMillis()))
                .maxSnapshotAgeMillis(Optional.empty())
                .minSnapshotsToKeep(Optional.empty())
                .build(),
            CommitStats.SnapshotRef.builder()
                .name("main")
                .snapshotId(3L)
                .branch(true)
                .maxRefAgeMillis(Optional.empty())
                .maxSnapshotAgeMillis(Optional.of(Duration.ofDays(3).toMillis()))
                .minSnapshotsToKeep(Optional.of(2))
                .build()),
        stats.getRefs());
  }

  @Test
  void testPublisherIsRequired() {
    Assertions.assertThrows(
        NullPointerException.class, () -> new CommitStatsPublishOperation(null));
  }

  @Test
  void testGetNameIsStable() {
    Assertions.assertEquals("commit-stats-publish", op.getName());
  }
}
