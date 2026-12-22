package com.linkedin.openhouse.internal.catalog;

import static com.linkedin.openhouse.internal.catalog.mapper.HouseTableSerdeUtils.getCanonicalFieldName;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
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
  void testPublishedStatsCarryTheSnapshotExpirationAssessmentAsOfTheCommit() throws Exception {
    Instant committedAt = Instant.parse("2026-12-21T12:00:00Z");
    Instant replacedAt = committedAt.minus(Duration.ofDays(4));
    TableMetadata md = metadataWith(propsWith("uuid-123", "true"));
    when(md.lastUpdatedMillis()).thenReturn(committedAt.toEpochMilli());
    List<Snapshot> snapshots =
        Arrays.asList(
            snapshot(1L, null, replacedAt, DataOperations.APPEND),
            snapshot(2L, 1L, committedAt, DataOperations.DELETE));
    when(md.snapshots()).thenReturn(snapshots);
    when(md.refs())
        .thenReturn(Collections.singletonMap("main", SnapshotRef.branchBuilder(2L).build()));

    op.execute(new PostCommitContext(TABLE, md, CommitType.DATA_UPDATE, "uuid-123"));

    CommitStats stats = published.get(0);
    Assertions.assertEquals(
        Optional.of(replacedAt.plus(Duration.ofDays(3))),
        stats.getSnapshotExpiration().getExpirableSince());
    Assertions.assertEquals(committedAt, stats.getSnapshotExpiration().getMetadataUpdatedAt());
    Assertions.assertTrue(stats.getSnapshotExpiration().isRetainedDeletes());
  }

  @Test
  void testMetadataOnlyCommitIsAssessedAsOfItsMetadataTime() throws Exception {
    Instant committedAt = Instant.parse("2026-12-21T12:00:00Z");
    Instant appendedAt = committedAt.minus(Duration.ofDays(4));
    TableMetadata md = metadataWith(propsWith("uuid-123", "true"));
    when(md.lastUpdatedMillis()).thenReturn(committedAt.toEpochMilli());
    List<Snapshot> snapshots =
        Arrays.asList(
            snapshot(1L, null, appendedAt, DataOperations.APPEND),
            snapshot(2L, 1L, committedAt.minus(Duration.ofHours(84)), DataOperations.DELETE));
    when(md.snapshots()).thenReturn(snapshots);
    when(md.refs())
        .thenReturn(Collections.singletonMap("main", SnapshotRef.branchBuilder(2L).build()));

    op.execute(new PostCommitContext(TABLE, md, CommitType.METADATA_UPDATE, "uuid-123"));

    CommitStats stats = published.get(0);
    Assertions.assertEquals(
        Optional.of(appendedAt.plus(Duration.ofDays(3))),
        stats.getSnapshotExpiration().getExpirableSince());
    Assertions.assertEquals(committedAt, stats.getSnapshotExpiration().getAssessedAt());
  }

  private static Snapshot snapshot(long id, Long parentId, Instant createdAt, String operation) {
    Snapshot snapshot = mock(Snapshot.class);
    when(snapshot.snapshotId()).thenReturn(id);
    when(snapshot.parentId()).thenReturn(parentId);
    when(snapshot.timestampMillis()).thenReturn(createdAt.toEpochMilli());
    when(snapshot.operation()).thenReturn(operation);
    when(snapshot.summary()).thenReturn(Collections.emptyMap());
    return snapshot;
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
