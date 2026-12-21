package com.linkedin.openhouse.internal.catalog;

import static com.linkedin.openhouse.internal.catalog.mapper.HouseTableSerdeUtils.getCanonicalFieldName;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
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
  void publishesOnlyChangedReplicationConfigWithoutStatsOptIn() throws Exception {
    String config =
        "\"replication\":{\"config\":[{\"destination\":\"test\",\"interval\":\"12H\"}]}";
    Map<String, String> properties = propsWith("uuid-123", null);
    properties.put(getCanonicalFieldName("policies"), "{" + config + "}");
    TableMetadata md = metadataWith(properties);
    ReplicationPolicyPublishOperation replication =
        new ReplicationPolicyPublishOperation(
            (event, revision, destinations) -> {
              Assertions.assertEquals(
                  revision == 3 ? Map.of() : Map.of("test", "12H"), destinations);
              published.add(event);
            });
    replication.execute(
        new PostCommitContext(TABLE, md, CommitType.METADATA_UPDATE, "uuid-123", "{}", 1));
    replication.execute(
        new PostCommitContext(
            TABLE,
            md,
            CommitType.METADATA_UPDATE,
            "uuid-123",
            "{\"unrelated\":1," + config + "}",
            2));
    replication.execute(
        new PostCommitContext(
            TABLE,
            metadataWith(propsWith("uuid-123", null)),
            CommitType.METADATA_UPDATE,
            "uuid-123",
            "{" + config + "}",
            3));
    Map<String, String> rescheduled = propsWith("uuid-123", null);
    rescheduled.put(
        getCanonicalFieldName("policies"),
        "{"
            + config.replace("\"interval\"", "\"cronSchedule\":\"0 0 1 * * ?\",\"interval\"")
            + "}");
    replication.execute(
        new PostCommitContext(
            TABLE,
            metadataWith(rescheduled),
            CommitType.METADATA_UPDATE,
            "uuid-123",
            "{" + config + "}",
            4));
    Assertions.assertEquals(3, published.size());
    Assertions.assertEquals(properties, published.get(0).getTableProperties());
    Assertions.assertFalse(
        published.get(1).getTableProperties().containsKey(getCanonicalFieldName("policies")));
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
  void testPublisherIsRequired() {
    Assertions.assertThrows(
        NullPointerException.class, () -> new CommitStatsPublishOperation(null));
  }

  @Test
  void testGetNameIsStable() {
    Assertions.assertEquals("commit-stats-publish", op.getName());
  }
}
