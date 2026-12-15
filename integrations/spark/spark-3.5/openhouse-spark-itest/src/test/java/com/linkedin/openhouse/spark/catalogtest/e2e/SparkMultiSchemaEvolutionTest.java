package com.linkedin.openhouse.spark.catalogtest.e2e;

import com.linkedin.openhouse.javaclient.OpenHouseCatalog;
import com.linkedin.openhouse.tablestest.OpenHouseSparkITest;
import java.util.HashMap;
import java.util.Map;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.NullOrder;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SchemaParser;
import org.apache.iceberg.SnapshotRef;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.types.Types;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class SparkMultiSchemaEvolutionTest extends OpenHouseSparkITest {

  @Test
  void testMultiSchemaEvolution() throws Exception {
    SparkSession spark = null;
    try {
      spark = getSparkSession();
      spark.sql(
          "CREATE TABLE openhouse.multiSchemaTest.t1 (name string, id int) TBLPROPERTIES ('openhouse.tableType' = 'REPLICA_TABLE');");
      spark.sql("INSERT INTO openhouse.multiSchemaTest.t1 VALUES ('Alice', 1)");
      spark.sql("INSERT INTO openhouse.multiSchemaTest.t1 VALUES ('Bob', 2), ('Charlie', 3)");
      TableIdentifier tableIdentifier = TableIdentifier.of("multiSchemaTest", "t1");
      OpenHouseCatalog ohCatalog = (OpenHouseCatalog) getOpenHouseCatalog(spark);
      TableOperations ops = ohCatalog.newTableOps(tableIdentifier);
      Schema evolvedSchema =
          new Schema(
              Types.NestedField.optional(1, "name", Types.StringType.get()),
              Types.NestedField.optional(2, "id", Types.IntegerType.get()),
              Types.NestedField.optional(3, "newCol", Types.IntegerType.get()));
      Schema finalEvolvedSchema =
          new Schema(
              Types.NestedField.optional(1, "name", Types.StringType.get()),
              Types.NestedField.optional(2, "id", Types.IntegerType.get()),
              Types.NestedField.optional(3, "newCol1", Types.IntegerType.get()),
              Types.NestedField.optional(4, "newCol2", Types.IntegerType.get()));

      TableMetadata metadata = ops.current();
      TableMetadata evolvedMetadata =
          TableMetadata.buildFrom(metadata)
              .addSchema(evolvedSchema, evolvedSchema.highestFieldId())
              .build();
      TableMetadata finalEvolvedMetadata =
          TableMetadata.buildFrom(evolvedMetadata)
              .addSchema(finalEvolvedSchema, finalEvolvedSchema.highestFieldId())
              .setCurrentSchema(2)
              .build();

      Assertions.assertEquals(finalEvolvedMetadata.schemas().size(), 3);
      ops.commit(metadata, finalEvolvedMetadata);
      TableMetadata result = ops.current();
      Assertions.assertEquals(3, result.schemas().size());
      Assertions.assertTrue(result.schema().sameSchema(finalEvolvedSchema));
    } finally {
      if (spark != null) {
        spark.sql("DROP TABLE openhouse.multiSchemaTest.t1");
      }
    }
  }

  @Test
  void testSingleSchemaEvolution() throws Exception {
    SparkSession spark = null;
    try {
      spark = getSparkSession();
      spark.sql(
          "CREATE TABLE openhouse.multiSchemaTest.t1 (name string, id int) TBLPROPERTIES ('openhouse.tableType' = 'REPLICA_TABLE');");
      spark.sql("INSERT INTO openhouse.multiSchemaTest.t1 VALUES ('Alice', 1)");
      spark.sql("INSERT INTO openhouse.multiSchemaTest.t1 VALUES ('Bob', 2), ('Charlie', 3)");
      TableIdentifier tableIdentifier = TableIdentifier.of("multiSchemaTest", "t1");
      OpenHouseCatalog ohCatalog = (OpenHouseCatalog) getOpenHouseCatalog(spark);
      TableOperations ops = ohCatalog.newTableOps(tableIdentifier);
      Schema finalEvolvedSchema =
          new Schema(
              Types.NestedField.optional(1, "name", Types.StringType.get()),
              Types.NestedField.optional(2, "id", Types.IntegerType.get()),
              Types.NestedField.optional(3, "newCol", Types.IntegerType.get()));

      TableMetadata metadata = ops.current();
      TableMetadata finalEvolvedMetadata =
          TableMetadata.buildFrom(metadata)
              .addSchema(finalEvolvedSchema, finalEvolvedSchema.highestFieldId())
              .setCurrentSchema(1)
              .build();

      Assertions.assertEquals(finalEvolvedMetadata.schemas().size(), 2);
      ops.commit(metadata, finalEvolvedMetadata);
      TableMetadata result = ops.current();
      Assertions.assertEquals(2, result.schemas().size());
      Assertions.assertTrue(result.schema().sameSchema(finalEvolvedSchema));
    } finally {
      if (spark != null) {
        spark.sql("DROP TABLE openhouse.multiSchemaTest.t1");
      }
    }
  }

  @Test
  void testReplicaSyncKeepsSourceSchemaIds() throws Exception {
    SparkSession spark = null;
    try {
      spark = getSparkSession();
      spark.sql(
          "CREATE TABLE openhouse.multiSchemaTest.t3 (name string, id int) TBLPROPERTIES ('openhouse.tableType' = 'REPLICA_TABLE');");
      spark.sql("INSERT INTO openhouse.multiSchemaTest.t3 VALUES ('Alice', 1)");
      OpenHouseCatalog ohCatalog = (OpenHouseCatalog) getOpenHouseCatalog(spark);
      TableOperations ops = ohCatalog.newTableOps(TableIdentifier.of("multiSchemaTest", "t3"));
      TableMetadata replica = ops.current();
      Schema s1 =
          new Schema(
              Types.NestedField.optional(1, "name", Types.StringType.get()),
              Types.NestedField.optional(2, "id", Types.IntegerType.get()),
              Types.NestedField.optional(3, "newCol1", Types.IntegerType.get()));
      Schema s2 =
          new Schema(
              Types.NestedField.optional(1, "name", Types.StringType.get()),
              Types.NestedField.optional(2, "id", Types.IntegerType.get()),
              Types.NestedField.optional(4, "newCol2", Types.IntegerType.get()));
      Map<String, String> sourceProperties = new HashMap<>();
      sourceProperties.put("openhouse.tableType", "PRIMARY_TABLE");
      sourceProperties.put("openhouse.clusterId", "sourceCluster");
      // The source evolved twice since the last sync; s2 drops newCol1, which a primary commit's
      // schema evolution check would reject. The new branch sends the commit through the
      // snapshots API, as replication commits carrying snapshots are.
      TableMetadata source =
          TableMetadata.buildFrom(replica)
              .setCurrentSchema(s1, 3)
              .setCurrentSchema(s2, 4)
              .setProperties(sourceProperties)
              .setRef(
                  "replicated",
                  SnapshotRef.branchBuilder(replica.currentSnapshot().snapshotId()).build())
              .build();

      ops.commit(replica, source);

      TableMetadata result = ops.refresh();
      Assertions.assertEquals(3, result.schemas().size());
      Assertions.assertTrue(result.schemasById().get(1).sameSchema(s1));
      Assertions.assertTrue(result.schemasById().get(2).sameSchema(s2));
      Assertions.assertEquals(2, result.currentSchemaId());
      Assertions.assertNotNull(result.ref("replicated"));
    } finally {
      if (spark != null) {
        spark.sql("DROP TABLE openhouse.multiSchemaTest.t3");
      }
    }
  }

  @Test
  void testMultiSchemaEvolutionColumnOrderingOnCreate() throws Exception {
    SparkSession spark = null;
    try {
      spark = getSparkSession();
      TableIdentifier tableIdentifier = TableIdentifier.of("multiSchemaTest", "t2");
      OpenHouseCatalog ohCatalog = (OpenHouseCatalog) getOpenHouseCatalog(spark);
      Schema schemaColumnOrdering =
          new Schema(
              Types.NestedField.optional(2, "name", Types.StringType.get()),
              Types.NestedField.optional(1, "id", Types.IntegerType.get()),
              Types.NestedField.optional(4, "newCol1", Types.IntegerType.get()),
              Types.NestedField.optional(3, "newCol2", Types.IntegerType.get()));
      Map<String, String> tableProperties = new HashMap<>();
      tableProperties.put("openhouse.tableType", "REPLICA_TABLE");
      tableProperties.put("openhouse.isTableReplicated", "true");
      tableProperties.put("client.table.schema", SchemaParser.toJson(schemaColumnOrdering));
      ohCatalog.createTable(tableIdentifier, schemaColumnOrdering, null, tableProperties);
      TableOperations ops = ohCatalog.newTableOps(tableIdentifier);
      TableMetadata metadata = ops.current();
      Assertions.assertEquals(metadata.schema().findColumnName(2), "name");
      Assertions.assertTrue(metadata.schema().sameSchema(schemaColumnOrdering));
      Schema schemaColumnOrdering2 =
          new Schema(
              Types.NestedField.optional(2, "name", Types.StringType.get()),
              Types.NestedField.optional(1, "id", Types.IntegerType.get()),
              Types.NestedField.optional(4, "newCol1", Types.IntegerType.get()),
              Types.NestedField.optional(3, "newCol2", Types.IntegerType.get()),
              Types.NestedField.optional(5, "newCol3", Types.IntegerType.get()));

      Schema schemaColumnOrdering3 =
          new Schema(
              Types.NestedField.optional(2, "name", Types.StringType.get()),
              Types.NestedField.optional(1, "id", Types.IntegerType.get()),
              Types.NestedField.optional(4, "newCol1", Types.IntegerType.get()),
              Types.NestedField.optional(3, "newCol2", Types.IntegerType.get()),
              Types.NestedField.optional(5, "newCol3", Types.IntegerType.get()),
              Types.NestedField.optional(6, "newCol4", Types.IntegerType.get()),
              Types.NestedField.optional(7, "newCol5", Types.IntegerType.get()));

      Schema schemaColumnOrdering4 =
          new Schema(
              Types.NestedField.optional(2, "name", Types.StringType.get()),
              Types.NestedField.optional(1, "id", Types.IntegerType.get()),
              Types.NestedField.optional(4, "newCol1", Types.IntegerType.get()),
              Types.NestedField.optional(3, "newCol2", Types.IntegerType.get()),
              Types.NestedField.optional(5, "newCol3", Types.IntegerType.get()),
              Types.NestedField.optional(6, "newCol4", Types.IntegerType.get()),
              Types.NestedField.optional(7, "newCol5", Types.IntegerType.get()),
              Types.NestedField.optional(8, "newCol6", Types.IntegerType.get()));

      TableMetadata evolvedMetadata =
          TableMetadata.buildFrom(metadata)
              .addSchema(schemaColumnOrdering2, schemaColumnOrdering2.highestFieldId())
              .build();
      TableMetadata secondaryEvolvedMetadata =
          TableMetadata.buildFrom(evolvedMetadata)
              .addSchema(schemaColumnOrdering3, schemaColumnOrdering3.highestFieldId())
              .setCurrentSchema(2)
              .build();
      TableMetadata finalEvolvedMetadata =
          TableMetadata.buildFrom(secondaryEvolvedMetadata)
              .addSchema(schemaColumnOrdering4, schemaColumnOrdering4.highestFieldId())
              .setCurrentSchema(3)
              .build();

      Assertions.assertEquals(finalEvolvedMetadata.schemas().size(), 4);
      ops.commit(metadata, finalEvolvedMetadata);
      TableMetadata result = ops.current();
      Assertions.assertEquals(4, result.schemas().size());
      // Validate ordering of columns persists on creation
      Assertions.assertEquals(result.schema().findColumnName(2), "name");
      Assertions.assertTrue(result.schema().sameSchema(schemaColumnOrdering4));
    } finally {
      if (spark != null) {
        spark.sql("DROP TABLE openhouse.multiSchemaTest.t2");
      }
    }
  }

  @Test
  void testSnapshotBearingCreateBindsLayoutAfterSchemaHistory() throws Exception {
    OpenHouseCatalog catalog = (OpenHouseCatalog) getOpenHouseCatalog(getSparkSession());
    TableIdentifier replicaId = TableIdentifier.of("multiSchemaTest", "createWithEvolvedLayout");
    try {
      Table source =
          catalog.createTable(
              replicaId, new Schema(Types.NestedField.optional(1, "id", Types.LongType.get())));
      source.updateSchema().addColumn("layout_key", Types.TimestampType.withoutZone()).commit();
      source.updateSchema().addColumn("payload", Types.StringType.get()).commit();
      source.replaceSortOrder().desc("layout_key", NullOrder.NULLS_LAST).commit();
      source
          .newAppend()
          .appendFile(
              DataFiles.builder(source.spec())
                  .withPath(source.location() + "/data.parquet")
                  .withRecordCount(1)
                  .withFileSizeInBytes(1)
                  .build())
          .commit();
      TableMetadata sourceMetadata = ((BaseTable) source).operations().current();
      // Retain the files and their catalog-qualified paths for the snapshot-bearing create.
      catalog.dropTable(replicaId, false);
      Map<String, String> properties = new HashMap<>(sourceMetadata.properties());
      properties.put("openhouse.tableType", "REPLICA_TABLE");
      properties.put("client.table.schema", SchemaParser.toJson(sourceMetadata.schema()));
      TableOperations replicaOps = catalog.newTableOps(replicaId);

      // A null base plus snapshots uses the snapshots API's creation path, including its mapper.
      replicaOps.commit(
          null, TableMetadata.buildFrom(sourceMetadata).setProperties(properties).build());

      TableMetadata replica = replicaOps.refresh();
      Assertions.assertEquals(
          sourceMetadata.schemasById().keySet(), replica.schemasById().keySet());
      sourceMetadata
          .schemasById()
          .forEach(
              (id, schema) ->
                  Assertions.assertTrue(schema.sameSchema(replica.schemasById().get(id))));
      Assertions.assertEquals(sourceMetadata.currentSchemaId(), replica.currentSchemaId());
      Assertions.assertTrue(sourceMetadata.sortOrder().sameOrder(replica.sortOrder()));
      Assertions.assertTrue(sourceMetadata.spec().compatibleWith(replica.spec()));
      Assertions.assertEquals(
          sourceMetadata.currentSnapshot().snapshotId(), replica.currentSnapshot().snapshotId());
      Assertions.assertEquals(
          sourceMetadata.currentSnapshot().schemaId(), replica.currentSnapshot().schemaId());
    } finally {
      catalog.dropTable(replicaId, false);
    }
  }
}
