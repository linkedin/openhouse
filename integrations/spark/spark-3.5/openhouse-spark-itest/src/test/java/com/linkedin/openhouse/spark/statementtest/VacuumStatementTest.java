package com.linkedin.openhouse.spark.statementtest;

import com.linkedin.openhouse.spark.sql.catalyst.parser.extensions.OpenhouseParseException;
import java.nio.file.Files;
import java.util.concurrent.TimeUnit;
import lombok.SneakyThrows;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.iceberg.Table;
import org.apache.iceberg.spark.Spark3Util;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

@TestInstance(TestInstance.Lifecycle.PER_CLASS)
public class VacuumStatementTest {

  private static SparkSession spark = null;

  private long snapshotCount(String table) {
    return spark.sql("SELECT * FROM " + table + ".snapshots").count();
  }

  private long rowCount(String table) {
    return spark.sql("SELECT * FROM " + table).count();
  }

  @Test
  public void testVacuumExpiresSnapshots() {
    // Three inserts create three snapshots.
    Assertions.assertEquals(3, snapshotCount("openhouse.db.table"));

    // RETAIN 0 HOURS expires everything but the current snapshot; the table stays readable.
    spark.sql("VACUUM openhouse.db.table RETAIN 0 HOURS").collect();

    Assertions.assertEquals(1, snapshotCount("openhouse.db.table"));
    Assertions.assertEquals(3, rowCount("openhouse.db.table"));
  }

  @Test
  public void testVacuumWithDefaultRetentionSucceeds() {
    // No RETAIN: the table's default retention applies. Table remains readable.
    spark.sql("VACUUM openhouse.db.table").collect();
    Assertions.assertEquals(3, rowCount("openhouse.db.table"));
  }

  @Test
  public void testVacuumHonorsHistoryPolicyVersions() {
    // All 3 snapshots are inside maxAge, so only versions=2 applies: like the scheduled expiration
    // job, VACUUM caps the remaining snapshots at the last 2.
    setHistoryPolicy(3, 2);
    Assertions.assertEquals(3, snapshotCount("openhouse.db.table"));

    spark.sql("VACUUM openhouse.db.table").collect();

    Assertions.assertEquals(2, snapshotCount("openhouse.db.table"));
    Assertions.assertEquals(3, rowCount("openhouse.db.table"));
  }

  @Test
  public void testVacuumVersionsOnlyHistoryPolicyKeepsSnapshots() {
    // A versions-only policy is stored with maxAge=0. Like the scheduled expiration job, VACUUM
    // treats that as the default age, so all 3 recent snapshots stay within versions=5.
    setHistoryPolicy(0, 5);

    spark.sql("VACUUM openhouse.db.table").collect();

    Assertions.assertEquals(3, snapshotCount("openhouse.db.table"));
    Assertions.assertEquals(3, rowCount("openhouse.db.table"));
  }

  @Test
  public void testVacuumRemoveOrphanFilesPreservesLiveData() {
    // A 24-hour window is safely above Iceberg's orphan-file removal floor and must not delete any
    // file the table references, so all rows remain.
    spark.sql("VACUUM openhouse.db.table REMOVE ORPHAN FILES RETAIN 24 HOURS").collect();
    Assertions.assertEquals(3, rowCount("openhouse.db.table"));
  }

  @Test
  public void testVacuumRemoveOrphanFilesUsesThreeDayDefault() {
    Path expiredOrphan = createOrphanFile("expired-orphan", 4);
    Path retainedOrphan = createOrphanFile("retained-orphan", 2);

    spark.sql("VACUUM openhouse.db.table REMOVE ORPHAN FILES").collect();

    Assertions.assertFalse(exists(expiredOrphan));
    Assertions.assertTrue(exists(retainedOrphan));
    Assertions.assertEquals(3, rowCount("openhouse.db.table"));
  }

  @Test
  public void testVacuumRejectsMalformedPolicyBeforeDeletingOrphans() {
    Path orphan = createOrphanFile("orphan-before-invalid-policy", 4);
    spark.sql("ALTER TABLE openhouse.db.table SET TBLPROPERTIES ('policies' = 'not json')").show();

    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> spark.sql("VACUUM openhouse.db.table REMOVE ORPHAN FILES").collect());

    Assertions.assertTrue(exists(orphan));
  }

  @Test
  public void testVacuumLowerCase() {
    spark.sql("vacuum openhouse.db.table retain 0 hours").collect();
    Assertions.assertEquals(1, snapshotCount("openhouse.db.table"));
  }

  @Test
  public void testVacuumNonOpenhouseTableThrows() {
    Assertions.assertThrows(
        Exception.class, () -> spark.sql("VACUUM openhouse.db.not_openhouse").collect());
  }

  @Test
  public void testVacuumHcrEnabledThrows() {
    Path orphan = createOrphanFile("hcr-orphan", 4);
    spark
        .sql(
            "ALTER TABLE openhouse.db.table SET TBLPROPERTIES ('retention.backup.enabled' = 'true')")
        .show();

    Assertions.assertThrows(
        UnsupportedOperationException.class,
        () -> spark.sql("VACUUM openhouse.db.table REMOVE ORPHAN FILES RETAIN 0 HOURS").collect());
    Assertions.assertEquals(3, snapshotCount("openhouse.db.table"));
    Assertions.assertTrue(exists(orphan));
  }

  @Test
  public void testVacuumNotEnabledThrows() {
    // VACUUM is Alpha and opt-in: an OpenHouse table that has not set vacuum.enabled=true is
    // rejected.
    Assertions.assertThrows(
        UnsupportedOperationException.class,
        () -> spark.sql("VACUUM openhouse.db.not_enabled").collect());
  }

  @Test
  public void testVacuumInvalidSyntaxThrows() {
    Assertions.assertThrows(
        OpenhouseParseException.class,
        () -> spark.sql("VACUUM openhouse.db.table RETAIN 5 DAYS").collect());
  }

  private void setHistoryPolicy(int maxAgeDays, int versions) {
    spark
        .sql(
            String.format(
                "ALTER TABLE openhouse.db.table SET TBLPROPERTIES ('policies' = "
                    + "'{\"history\":{\"maxAge\":%d,\"granularity\":\"DAY\",\"versions\":%d}}')",
                maxAgeDays, versions))
        .show();
  }

  @SneakyThrows
  private Path createOrphanFile(String name, int daysOld) {
    Table table = Spark3Util.loadIcebergTable(spark, "openhouse.db.table");
    Path orphan = new Path(table.location(), "data/" + name);
    FileSystem fileSystem = orphan.getFileSystem(spark.sparkContext().hadoopConfiguration());
    try (FSDataOutputStream output = fileSystem.create(orphan, true)) {
      output.writeUTF("orphan");
    }
    fileSystem.setTimes(orphan, System.currentTimeMillis() - TimeUnit.DAYS.toMillis(daysOld), -1);
    return orphan;
  }

  @SneakyThrows
  private boolean exists(Path path) {
    return path.getFileSystem(spark.sparkContext().hadoopConfiguration()).exists(path);
  }

  @SneakyThrows
  @BeforeAll
  public void setupSpark() {
    Path unittest = new Path(Files.createTempDirectory("unittest").toString());
    spark =
        SparkSession.builder()
            .master("local[2]")
            .config(
                "spark.sql.extensions",
                ("org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions,"
                    + "com.linkedin.openhouse.spark.extensions.OpenhouseSparkSessionExtensions"))
            .config("spark.sql.catalog.openhouse", "org.apache.iceberg.spark.SparkCatalog")
            .config("spark.sql.catalog.openhouse.type", "hadoop")
            .config("spark.sql.catalog.openhouse.warehouse", unittest.toString())
            .getOrCreate();
  }

  @BeforeEach
  public void setup() {
    spark
        .sql(
            "CREATE TABLE openhouse.db.table (id bigint, data string, `openhouse.tableId` string) USING iceberg")
        .show();
    spark
        .sql(
            "ALTER TABLE openhouse.db.table SET TBLPROPERTIES ("
                + "'openhouse.tableId' = 'tableid', 'vacuum.enabled' = 'true')")
        .show();
    spark.sql("INSERT INTO openhouse.db.table VALUES (1, 'a', 'tableid')").show();
    spark.sql("INSERT INTO openhouse.db.table VALUES (2, 'b', 'tableid')").show();
    spark.sql("INSERT INTO openhouse.db.table VALUES (3, 'c', 'tableid')").show();

    // OpenHouse table that has NOT opted into the Alpha VACUUM feature.
    spark
        .sql(
            "CREATE TABLE openhouse.db.not_enabled (id bigint, data string, `openhouse.tableId` string) USING iceberg")
        .show();
    spark
        .sql(
            "ALTER TABLE openhouse.db.not_enabled SET TBLPROPERTIES ('openhouse.tableId' = 'tableid')")
        .show();

    spark
        .sql("CREATE TABLE openhouse.db.not_openhouse (id bigint, data string) USING iceberg")
        .show();
  }

  @AfterEach
  public void tearDown() {
    spark.sql("DROP TABLE IF EXISTS openhouse.db.table").show();
    spark.sql("DROP TABLE IF EXISTS openhouse.db.not_enabled").show();
    spark.sql("DROP TABLE IF EXISTS openhouse.db.not_openhouse").show();
  }

  @AfterAll
  public void tearDownSpark() {
    spark.close();
  }
}
