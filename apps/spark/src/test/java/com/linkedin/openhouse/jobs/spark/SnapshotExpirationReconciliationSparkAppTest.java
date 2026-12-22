package com.linkedin.openhouse.jobs.spark;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.linkedin.openhouse.common.metrics.DefaultOtelConfig;
import com.linkedin.openhouse.common.metrics.OtelEmitter;
import com.linkedin.openhouse.jobs.spark.SnapshotExpirationReconciliationSparkApp.Category;
import com.linkedin.openhouse.jobs.spark.SnapshotExpirationReconciliationSparkApp.ReconciliationFailedException;
import com.linkedin.openhouse.jobs.spark.SnapshotExpirationReconciliationSparkApp.Summary;
import com.linkedin.openhouse.jobs.util.AppsOtelEmitter;
import com.linkedin.openhouse.optimizer.expiration.SnapshotExpirationAssessment;
import com.linkedin.openhouse.tablestest.OpenHouseSparkITest;
import com.sun.net.httpserver.HttpServer;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.Collections;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import org.apache.commons.io.IOUtils;
import org.apache.iceberg.Table;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

/**
 * Local integration tests for {@link SnapshotExpirationReconciliationSparkApp} against a real local
 * Spark session and catalog. Tests that report to the optimizer point the job at a local HTTP
 * server standing in for the Optimizer Service.
 */
public class SnapshotExpirationReconciliationSparkAppTest extends OpenHouseSparkITest {
  private static final Instant NOW = Instant.parse("2026-12-21T12:00:00Z");

  private final OtelEmitter otelEmitter =
      new AppsOtelEmitter(Arrays.asList(DefaultOtelConfig.getOpenTelemetry()));

  @Test
  public void everyTableInTheDatabaseIsAssessedFromTheCatalog() throws Exception {
    try (Operations ops = Operations.withCatalog(getSparkSession(), otelEmitter)) {
      createDueAndClearTables(ops);
      SnapshotExpirationReconciliationSparkApp app =
          new SnapshotExpirationReconciliationSparkApp(
              "test-job",
              null,
              otelEmitter,
              Collections.singletonList("db_se_reconcile"),
              Optional.empty(),
              2,
              Duration.ofHours(72),
              Duration.ofHours(48));

      Summary summary = app.reconcile(ops);

      Assertions.assertEquals(1, summary.count(Category.DUE));
      Assertions.assertEquals(1, summary.count(Category.CLEAR));
      Assertions.assertEquals(0, summary.count(Category.UNREADABLE));
      Assertions.assertEquals(0, summary.getReportsFailed());
    }
  }

  @Test
  public void eachTableIsReportedToTheOptimizerWithItsAssessment() throws Exception {
    Map<String, String> requestBodiesByPath = new ConcurrentHashMap<>();
    HttpServer optimizer = HttpServer.create(new InetSocketAddress("localhost", 0), 0);
    optimizer.createContext(
        "/v1/optimizer/stats/",
        exchange -> {
          try (InputStream body = exchange.getRequestBody()) {
            requestBodiesByPath.put(
                exchange.getRequestMethod() + " " + exchange.getRequestURI().getPath(),
                IOUtils.toString(body, StandardCharsets.UTF_8));
          }
          byte[] response = "{}".getBytes(StandardCharsets.UTF_8);
          exchange.getResponseHeaders().add("Content-Type", "application/json");
          exchange.sendResponseHeaders(200, response.length);
          exchange.getResponseBody().write(response);
          exchange.close();
        });
    optimizer.start();
    try (Operations ops = Operations.withCatalog(getSparkSession(), otelEmitter)) {
      createDueAndClearTables(ops);
      Table due = ops.getTable("db_se_reconcile.due");
      Table clear = ops.getTable("db_se_reconcile.clear");
      SnapshotExpirationReconciliationSparkApp app =
          new SnapshotExpirationReconciliationSparkApp(
              "test-job",
              null,
              otelEmitter,
              Collections.singletonList("db_se_reconcile"),
              Optional.of("http://localhost:" + optimizer.getAddress().getPort()),
              2,
              Duration.ofHours(72),
              Duration.ofHours(48));

      Summary summary = app.reconcile(ops);

      Assertions.assertEquals(1, summary.count(Category.DUE));
      Assertions.assertEquals(1, summary.count(Category.CLEAR));
      Assertions.assertEquals(0, summary.getReportsFailed());
      Assertions.assertEquals(2, requestBodiesByPath.size());
      JsonNode dueRequest =
          new ObjectMapper()
              .readTree(
                  requestBodiesByPath.get(
                      "PUT /v1/optimizer/stats/" + due.properties().get("openhouse.tableUUID")));
      Assertions.assertEquals("db_se_reconcile", dueRequest.get("databaseName").asText());
      Assertions.assertEquals("due", dueRequest.get("tableName").asText());
      Assertions.assertEquals(
          due.properties().get("openhouse.tableVersion"),
          dueRequest.get("stats").get("snapshot").get("tableVersion").asText());
      Assertions.assertTrue(dueRequest.get("snapshotExpiration").hasNonNull("expirableSince"));
      JsonNode clearRequest =
          new ObjectMapper()
              .readTree(
                  requestBodiesByPath.get(
                      "PUT /v1/optimizer/stats/" + clear.properties().get("openhouse.tableUUID")));
      Assertions.assertEquals("db_se_reconcile", clearRequest.get("databaseName").asText());
      Assertions.assertEquals("clear", clearRequest.get("tableName").asText());
      Assertions.assertFalse(clearRequest.get("snapshotExpiration").hasNonNull("expirableSince"));
    } finally {
      optimizer.stop(0);
    }
  }

  @Test
  public void tablesTheOptimizerRejectsKeepTheirCategoryAndFailTheJob() throws Exception {
    HttpServer optimizer = HttpServer.create(new InetSocketAddress("localhost", 0), 0);
    optimizer.createContext(
        "/v1/optimizer/stats/",
        exchange -> {
          exchange.sendResponseHeaders(400, -1);
          exchange.close();
        });
    optimizer.start();
    try (Operations ops = Operations.withCatalog(getSparkSession(), otelEmitter)) {
      createDueAndClearTables(ops);
      SnapshotExpirationReconciliationSparkApp app =
          new SnapshotExpirationReconciliationSparkApp(
              "test-job",
              null,
              otelEmitter,
              Collections.singletonList("db_se_reconcile"),
              Optional.of("http://localhost:" + optimizer.getAddress().getPort()),
              2,
              Duration.ofHours(72),
              Duration.ofHours(48));

      Summary summary = app.reconcile(ops);
      ReconciliationFailedException failure =
          Assertions.assertThrows(ReconciliationFailedException.class, () -> app.runInner(ops));

      Assertions.assertEquals(1, summary.count(Category.DUE));
      Assertions.assertEquals(1, summary.count(Category.CLEAR));
      Assertions.assertEquals(0, summary.count(Category.UNREADABLE));
      Assertions.assertEquals(2, summary.getReportsFailed());
      Assertions.assertEquals(
          "The optimizer stored none of the 2 tables read", failure.getMessage());
    } finally {
      optimizer.stop(0);
    }
  }

  @Test
  public void categoriesFollowHowLongWorkHasBeenRemovable() {
    SnapshotExpirationReconciliationSparkApp app =
        new SnapshotExpirationReconciliationSparkApp(
            "test-job",
            null,
            otelEmitter,
            Collections.singletonList("db_se_reconcile"),
            Optional.empty(),
            2,
            Duration.ofHours(72),
            Duration.ofHours(48));

    Assertions.assertEquals(Category.PAST_DEADLINE, app.categorize(removableFor(73)));
    Assertions.assertEquals(Category.AT_RISK, app.categorize(removableFor(49)));
    Assertions.assertEquals(Category.DUE, app.categorize(removableFor(1)));
    Assertions.assertEquals(
        Category.UNEXPIRABLE_DELETES,
        app.categorize(
            new SnapshotExpirationAssessment(NOW, NOW, Optional.empty(), Optional.empty(), true)));
    Assertions.assertEquals(
        Category.CLEAR,
        app.categorize(
            new SnapshotExpirationAssessment(
                NOW, NOW, Optional.empty(), Optional.of(NOW.plus(Duration.ofDays(1))), true)));
  }

  private static SnapshotExpirationAssessment removableFor(long hours) {
    return new SnapshotExpirationAssessment(
        NOW, NOW, Optional.of(NOW.minus(Duration.ofHours(hours))), Optional.empty(), false);
  }

  /**
   * Creates {@code db_se_reconcile.due}, whose older snapshots still reach a deleted row and fall
   * outside its two-version history policy, and {@code db_se_reconcile.clear}, which only appends.
   */
  private static void createDueAndClearTables(Operations ops) {
    createWithRows(ops, "db_se_reconcile.due", 2);
    ops.spark().sql("DELETE FROM db_se_reconcile.due WHERE data = 'v0'").show();
    ops.spark().sql("ALTER TABLE db_se_reconcile.due SET POLICY (HISTORY VERSIONS=2)").show();
    createWithRows(ops, "db_se_reconcile.clear", 1);
  }

  private static void createWithRows(Operations ops, String tableName, int rows) {
    ops.spark().sql(String.format("DROP TABLE IF EXISTS %s", tableName)).show();
    ops.spark().sql(String.format("CREATE TABLE %s (data string)", tableName)).show();
    for (int row = 0; row < rows; ++row) {
      ops.spark().sql(String.format("INSERT INTO %s VALUES ('v%d')", tableName, row)).show();
    }
  }
}
