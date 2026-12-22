package com.linkedin.openhouse.jobs.spark;

import com.linkedin.openhouse.common.metrics.DefaultOtelConfig;
import com.linkedin.openhouse.common.metrics.OtelEmitter;
import com.linkedin.openhouse.jobs.spark.SnapshotExpirationReconciliationSparkApp.Category;
import com.linkedin.openhouse.jobs.spark.SnapshotExpirationReconciliationSparkApp.Summary;
import com.linkedin.openhouse.jobs.util.AppsOtelEmitter;
import com.linkedin.openhouse.optimizer.expiration.SnapshotExpirationAssessment;
import com.linkedin.openhouse.tablestest.OpenHouseSparkITest;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.Collections;
import org.apache.iceberg.Table;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

/**
 * Local integration tests for {@link SnapshotExpirationReconciliationSparkApp} against a real local
 * Spark session and catalog. Reporting is skipped (no results endpoint) so the tests stay offline.
 */
public class SnapshotExpirationReconciliationSparkAppTest extends OpenHouseSparkITest {
  private static final Instant NOW = Instant.parse("2026-12-21T12:00:00Z");

  private final OtelEmitter otelEmitter =
      new AppsOtelEmitter(Arrays.asList(DefaultOtelConfig.getOpenTelemetry()));

  @Test
  public void everyTableInTheDatabaseIsAssessedFromTheCatalog() throws Exception {
    try (Operations ops = Operations.withCatalog(getSparkSession(), otelEmitter)) {
      createWithRows(ops, "db_se_reconcile.due", 2);
      Table due = ops.getTable("db_se_reconcile.due");
      long beforeDeleteSnapshotId = due.currentSnapshot().snapshotId();
      ops.spark().sql("DELETE FROM db_se_reconcile.due WHERE data = 'v0'").show();
      due.refresh();
      due.manageSnapshots().createTag("stale", beforeDeleteSnapshotId).commit();
      due.manageSnapshots().setMaxRefAgeMs("stale", 1).commit();
      createWithRows(ops, "db_se_reconcile.clear", 1);
      Thread.sleep(5);

      Summary summary = app().reconcile(ops);

      Assertions.assertEquals(1, summary.count(Category.DUE));
      Assertions.assertEquals(1, summary.count(Category.CLEAR));
      Assertions.assertEquals(0, summary.count(Category.UNREADABLE));
    }
  }

  @Test
  public void categoriesFollowHowLongWorkHasBeenRemovable() {
    SnapshotExpirationReconciliationSparkApp app = app();

    Assertions.assertEquals(Category.PAST_DEADLINE, app.categorize(removableFor(73)));
    Assertions.assertEquals(Category.AT_RISK, app.categorize(removableFor(49)));
    Assertions.assertEquals(Category.DUE, app.categorize(removableFor(1)));
    Assertions.assertEquals(
        Category.UNEXPIRABLE_DELETES,
        app.categorize(new SnapshotExpirationAssessment(NOW, NOW, null, null, true)));
    Assertions.assertEquals(
        Category.CLEAR,
        app.categorize(
            new SnapshotExpirationAssessment(NOW, NOW, null, NOW.plus(Duration.ofDays(1)), true)));
  }

  private SnapshotExpirationReconciliationSparkApp app() {
    return new SnapshotExpirationReconciliationSparkApp(
        "test-job",
        null,
        otelEmitter,
        Collections.singletonList("db_se_reconcile"),
        null,
        2,
        Duration.ofHours(72),
        Duration.ofHours(48));
  }

  private static SnapshotExpirationAssessment removableFor(long hours) {
    return new SnapshotExpirationAssessment(
        NOW, NOW, NOW.minus(Duration.ofHours(hours)), null, false);
  }

  private static void createWithRows(Operations ops, String tableName, int rows) {
    ops.spark().sql(String.format("DROP TABLE IF EXISTS %s", tableName)).show();
    ops.spark().sql(String.format("CREATE TABLE %s (data string)", tableName)).show();
    for (int row = 0; row < rows; ++row) {
      ops.spark().sql(String.format("INSERT INTO %s VALUES ('v%d')", tableName, row)).show();
    }
  }
}
