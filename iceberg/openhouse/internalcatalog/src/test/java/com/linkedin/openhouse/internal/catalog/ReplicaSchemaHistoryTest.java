package com.linkedin.openhouse.internal.catalog;

import static org.apache.iceberg.types.Types.NestedField.optional;

import com.linkedin.openhouse.common.exception.CommitRejectedException;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.stream.Collectors;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

class ReplicaSchemaHistoryTest {

  private static final String TABLE = "db.tbl";

  /** Source history: each schema adds one column to the previous one. */
  private static Schema schema(int schemaId) {
    Types.NestedField[] fields = new Types.NestedField[schemaId + 1];
    for (int i = 0; i <= schemaId; i++) {
      fields[i] = optional(i + 1, "c" + i, Types.StringType.get());
    }
    return new Schema(schemaId, Arrays.asList(fields));
  }

  /** A replica holding source schemas 0..{@code currentSchemaId}, the last one current. */
  private static TableMetadata replica(int currentSchemaId) {
    TableMetadata metadata =
        TableMetadata.newTableMetadata(
            schema(0), PartitionSpec.unpartitioned(), "/tmp/tbl", Collections.emptyMap());
    for (int id = 1; id <= currentSchemaId; id++) {
      metadata =
          TableMetadata.buildFrom(metadata)
              .setCurrentSchema(schema(id), schema(id).highestFieldId())
              .build();
    }
    return metadata;
  }

  private static List<Integer> ids(TableMetadata metadata) {
    return metadata.schemas().stream().map(Schema::schemaId).collect(Collectors.toList());
  }

  @Test
  void addsSchemasAtTheirSourceSchemaIds() {
    TableMetadata updated =
        ReplicaSchemaHistory.apply(
            TABLE, replica(1), Arrays.asList(schema(1), schema(2), schema(3)), 3);

    Assertions.assertEquals(Arrays.asList(0, 1, 2, 3), ids(updated));
    Assertions.assertEquals(3, updated.currentSchemaId());
    Assertions.assertTrue(updated.schemasById().get(2).sameSchema(schema(2)));
  }

  @Test
  void makesAnOlderSchemaCurrentWithoutAnEvolutionCheck() {
    // Schema 1 drops schema 3's columns; a primary commit would reject that as an evolution.
    TableMetadata updated =
        ReplicaSchemaHistory.apply(TABLE, replica(2), Arrays.asList(schema(3), schema(1)), 1);

    Assertions.assertEquals(Arrays.asList(0, 1, 2, 3), ids(updated));
    Assertions.assertEquals(1, updated.currentSchemaId());
  }

  @Test
  void addsNothingWhenTheReplicaHasEverySchema() {
    Assertions.assertTrue(
        ReplicaSchemaHistory.newSchemas(
                TABLE, replica(2).schemasById(), Collections.singletonList(schema(2)))
            .isEmpty());
  }

  @Test
  void rejectsASkippedSchemaId() {
    CommitRejectedException e =
        Assertions.assertThrows(
            CommitRejectedException.class,
            () ->
                ReplicaSchemaHistory.newSchemas(
                    TABLE, replica(1).schemasById(), Collections.singletonList(schema(3))));
    Assertions.assertTrue(e.getMessage().contains(ReplicaSchemaHistory.DIVERGED));
    Assertions.assertTrue(e.getMessage().contains("schema-id 3 is not the replica's next"));
  }

  @Test
  void rejectsASchemaIdTheReplicaHoldsADifferentSchemaAt() {
    Schema other = new Schema(1, Collections.singletonList(optional(9, "x", Types.LongType.get())));
    CommitRejectedException e =
        Assertions.assertThrows(
            CommitRejectedException.class,
            () ->
                ReplicaSchemaHistory.newSchemas(
                    TABLE, replica(1).schemasById(), Collections.singletonList(other)));
    Assertions.assertTrue(e.getMessage().contains("schema-id 1 differs from the replica's"));
  }

  @Test
  void rejectsANewSchemaIdForASchemaTheReplicaAlreadyHas() {
    // A replica whose ids drifted holds the source's schema 2 at schema-id 1.
    Schema drifted = new Schema(2, schema(1).columns());
    CommitRejectedException e =
        Assertions.assertThrows(
            CommitRejectedException.class,
            () ->
                ReplicaSchemaHistory.newSchemas(
                    TABLE, replica(1).schemasById(), Collections.singletonList(drifted)));
    Assertions.assertTrue(e.getMessage().contains("schema-id 2 repeats the replica's schema-id 1"));
  }

  @Test
  void rejectsAnUnknownCurrentSchemaId() {
    CommitRejectedException e =
        Assertions.assertThrows(
            CommitRejectedException.class,
            () -> ReplicaSchemaHistory.apply(TABLE, replica(1), Collections.emptyList(), 5));
    Assertions.assertTrue(e.getMessage().contains("current schema-id 5 is unknown"));
  }
}
