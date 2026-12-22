package com.linkedin.openhouse.jobs.spark;

import com.linkedin.openhouse.common.metrics.DefaultOtelConfig;
import com.linkedin.openhouse.common.metrics.OtelEmitter;
import com.linkedin.openhouse.jobs.util.AppsOtelEmitter;
import com.linkedin.openhouse.tablestest.OpenHouseSparkITest;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;
import org.apache.iceberg.Table;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

/**
 * Local integration tests for {@link BatchedSnapshotExpirationSparkApp} against a real local Spark
 * session and catalog. The optimizer callback is skipped (no results endpoint) so the tests stay
 * offline.
 */
public class BatchedSnapshotExpirationSparkAppTest extends OpenHouseSparkITest {
  private final OtelEmitter otelEmitter =
      new AppsOtelEmitter(Arrays.asList(DefaultOtelConfig.getOpenTelemetry()));

  @Test
  public void tableWithDeletedDataIsExpiredAndAppendOnlyTableIsLeftUnchanged() throws Exception {
    final String due = "db.batched_se_due";
    final String dormant = "db.batched_se_dormant";

    try (Operations ops = Operations.withCatalog(getSparkSession(), otelEmitter)) {
      createWithRows(ops, due, 2);
      Table dueTable = ops.getTable(due);
      long beforeDeleteSnapshotId = dueTable.currentSnapshot().snapshotId();
      ops.spark().sql(String.format("DELETE FROM %s WHERE data = 'v0'", due)).show();
      dueTable.refresh();
      dueTable.manageSnapshots().createTag("stale", beforeDeleteSnapshotId).commit();
      dueTable.manageSnapshots().setMaxRefAgeMs("stale", 1).commit();
      // An append-only table with an equally stale tag has no deleted data to expose.
      createWithRows(ops, dormant, 2);
      Table appendOnly = ops.getTable(dormant);
      appendOnly
          .manageSnapshots()
          .createTag("stale", appendOnly.history().get(0).snapshotId())
          .commit();
      appendOnly.manageSnapshots().setMaxRefAgeMs("stale", 1).commit();
      Table dormantTable = ops.getTable(dormant);
      String dormantMetadataBefore = metadataLocation(dormantTable);
      Thread.sleep(5);

      Assertions.assertTrue(
          BatchedSnapshotExpirationSparkApp.assess(dueTable).getExpirableSince().isPresent());
      Assertions.assertFalse(
          BatchedSnapshotExpirationSparkApp.assess(dormantTable).getExpirableSince().isPresent());

      newApp(entries(due, dormant)).runInner(ops);

      dueTable.refresh();
      dormantTable.refresh();
      Assertions.assertFalse(dueTable.refs().containsKey("stale"));
      Assertions.assertFalse(
          BatchedSnapshotExpirationSparkApp.assess(dueTable).getExpirableSince().isPresent());
      Assertions.assertEquals(dormantMetadataBefore, metadataLocation(dormantTable));
    }
  }

  @Test
  public void batchWhereEveryTableFailsThrows() throws Exception {
    final String missing = "db.batched_se_missing";

    try (Operations ops = Operations.withCatalog(getSparkSession(), otelEmitter)) {
      ops.spark().sql(String.format("DROP TABLE IF EXISTS %s", missing)).show();

      Assertions.assertThrows(RuntimeException.class, () -> newApp(entries(missing)).runInner(ops));
    }
  }

  private BatchedSnapshotExpirationSparkApp newApp(
      List<BatchedOrphanFilesDeletionSparkApp.BatchEntry> entries) {
    return new BatchedSnapshotExpirationSparkApp(
        "test-job", null, otelEmitter, entries, null, 2, true, ".backup");
  }

  private static List<BatchedOrphanFilesDeletionSparkApp.BatchEntry> entries(String... fqtns) {
    return Arrays.stream(fqtns)
        .map(
            fqtn ->
                BatchedOrphanFilesDeletionSparkApp.BatchEntry.builder()
                    .fqtn(fqtn)
                    .operationId("op-" + fqtn)
                    .databaseName(fqtn.split("\\.")[0])
                    .tableName(fqtn.split("\\.")[1])
                    .build())
        .collect(Collectors.toList());
  }

  private static String metadataLocation(Table table) {
    return ((org.apache.iceberg.HasTableOperations) table)
        .operations()
        .current()
        .metadataFileLocation();
  }

  private static void createWithRows(Operations ops, String tableName, int rows) {
    ops.spark().sql(String.format("DROP TABLE IF EXISTS %s", tableName)).show();
    ops.spark().sql(String.format("CREATE TABLE %s (data string)", tableName)).show();
    for (int row = 0; row < rows; ++row) {
      ops.spark().sql(String.format("INSERT INTO %s VALUES ('v%d')", tableName, row)).show();
    }
  }
}
