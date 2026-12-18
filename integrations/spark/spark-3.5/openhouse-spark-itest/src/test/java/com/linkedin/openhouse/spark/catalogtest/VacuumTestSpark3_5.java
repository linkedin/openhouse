package com.linkedin.openhouse.spark.catalogtest;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.linkedin.openhouse.tablestest.OpenHouseSparkITest;
import java.util.List;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.api.parallel.ExecutionMode;

@Execution(ExecutionMode.SAME_THREAD)
public class VacuumTestSpark3_5 extends OpenHouseSparkITest {

  private static final String DATABASE = "d1_vacuum";

  @AfterEach
  public void cleanupAfterTest() throws Exception {
    SparkSession spark = getSparkSession();
    List<Row> tables = spark.sql("SHOW TABLES IN openhouse." + DATABASE).collectAsList();
    for (Row table : tables) {
      spark.sql("DROP TABLE IF EXISTS openhouse." + DATABASE + "." + table.getString(1));
    }
  }

  @Test
  public void testVacuumRunsAgainstOpenHouseCatalog() throws Exception {
    SparkSession spark = getSparkSession();
    String tableName = "openhouse." + DATABASE + ".vacuum_" + System.currentTimeMillis();
    spark.sql("CREATE TABLE " + tableName + " (id bigint)");
    spark
        .sql("ALTER TABLE " + tableName + " SET TBLPROPERTIES ('vacuum.enabled' = 'true')")
        .collect();
    spark.sql("INSERT INTO " + tableName + " VALUES (1)").collect();
    spark.sql("INSERT INTO " + tableName + " VALUES (2)").collect();
    spark.sql("INSERT INTO " + tableName + " VALUES (3)").collect();

    assertEquals(3, spark.sql("SELECT * FROM " + tableName + ".snapshots").count());

    spark.sql("VACUUM " + tableName + " RETAIN 0 HOURS").collect();

    assertEquals(1, spark.sql("SELECT * FROM " + tableName + ".snapshots").count());
    assertEquals(3, spark.sql("SELECT * FROM " + tableName).count());
  }
}
