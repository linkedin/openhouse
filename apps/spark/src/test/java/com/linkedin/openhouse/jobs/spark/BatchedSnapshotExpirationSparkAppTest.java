package com.linkedin.openhouse.jobs.spark;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.linkedin.openhouse.common.metrics.DefaultOtelConfig;
import com.linkedin.openhouse.common.metrics.OtelEmitter;
import com.linkedin.openhouse.jobs.exception.OperationTaskException;
import com.linkedin.openhouse.jobs.util.AppsOtelEmitter;
import com.linkedin.openhouse.tablestest.OpenHouseSparkITest;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collections;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;
import java.util.stream.StreamSupport;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

/**
 * Local integration tests for {@link BatchedSnapshotExpirationSparkApp} against a real local Spark
 * session and catalog, with an HTTP server standing in for the optimizer.
 */
public class BatchedSnapshotExpirationSparkAppTest extends OpenHouseSparkITest {
  private final OtelEmitter otelEmitter =
      new AppsOtelEmitter(Arrays.asList(DefaultOtelConfig.getOpenTelemetry()));

  @Test
  public void tableBeyondItsHistoryVersionsIsExpiredWithItsDataFileAndReportsSuccess()
      throws Exception {
    Map<String, JsonNode> optimizerRequests = new ConcurrentHashMap<>();
    HttpServer optimizer = startOptimizer(optimizerRequests);
    try (Operations ops = Operations.withCatalog(getSparkSession(), otelEmitter)) {
      ops.spark().sql("DROP TABLE IF EXISTS db.batched_se_expired").show();
      ops.spark().sql("CREATE TABLE db.batched_se_expired (data string)").show();
      // The policy keeps the two newest snapshots, so expiration removes the first insert and the
      // delete. Those two snapshots are the only ones that reference the file holding 'v0'.
      ops.spark().sql("ALTER TABLE db.batched_se_expired SET POLICY (HISTORY VERSIONS=2)").show();
      ops.spark().sql("INSERT INTO db.batched_se_expired VALUES ('v0')").show();
      Table table = ops.getTable("db.batched_se_expired");
      long firstInsert = table.currentSnapshot().snapshotId();
      String firstInsertFile =
          ops.spark()
              .sql("SELECT file_path FROM db.batched_se_expired.files")
              .collectAsList()
              .get(0)
              .getString(0);
      ops.spark().sql("DELETE FROM db.batched_se_expired WHERE data = 'v0'").show();
      table.refresh();
      long delete = table.currentSnapshot().snapshotId();
      ops.spark().sql("INSERT INTO db.batched_se_expired VALUES ('v1')").show();
      table.refresh();
      long secondInsert = table.currentSnapshot().snapshotId();
      ops.spark().sql("INSERT INTO db.batched_se_expired VALUES ('v2')").show();
      table.refresh();
      long thirdInsert = table.currentSnapshot().snapshotId();
      Assertions.assertEquals(
          Arrays.asList(firstInsert, delete, secondInsert, thirdInsert),
          StreamSupport.stream(table.snapshots().spliterator(), false)
              .map(Snapshot::snapshotId)
              .collect(Collectors.toList()));
      Assertions.assertTrue(table.io().newInputFile(firstInsertFile).exists());

      new BatchedSnapshotExpirationSparkApp(
              "test-job",
              null,
              otelEmitter,
              Collections.singletonList(
                  BatchedSnapshotExpirationSparkApp.BatchEntry.builder()
                      .fqtn("db.batched_se_expired")
                      .operationId("op-expired")
                      .databaseName("db")
                      .tableName("batched_se_expired")
                      .build()),
              "http://localhost:" + optimizer.getAddress().getPort(),
              2,
              true,
              ".backup")
          .runInner(ops);

      table.refresh();
      Assertions.assertEquals(
          Arrays.asList(secondInsert, thirdInsert),
          StreamSupport.stream(table.snapshots().spliterator(), false)
              .map(Snapshot::snapshotId)
              .collect(Collectors.toList()));
      Assertions.assertFalse(table.io().newInputFile(firstInsertFile).exists());
      JsonNode report = optimizerRequests.get("POST /v1/optimizer/operations/op-expired/update");
      Assertions.assertEquals("SUCCESS", report.get("status").asText());
      Assertions.assertEquals("SNAPSHOT_EXPIRATION", report.get("operationType").asText());
      Assertions.assertEquals("batched_se_expired", report.get("tableName").asText());
    } finally {
      optimizer.stop(0);
    }
  }

  @Test
  public void tableThatFailsReportsFailedAndFailsTheBatch() throws Exception {
    Map<String, JsonNode> optimizerRequests = new ConcurrentHashMap<>();
    HttpServer optimizer = startOptimizer(optimizerRequests);
    try (Operations ops = Operations.withCatalog(getSparkSession(), otelEmitter)) {
      ops.spark().sql("DROP TABLE IF EXISTS db.batched_se_missing").show();
      BatchedSnapshotExpirationSparkApp app =
          new BatchedSnapshotExpirationSparkApp(
              "test-job",
              null,
              otelEmitter,
              Collections.singletonList(
                  BatchedSnapshotExpirationSparkApp.BatchEntry.builder()
                      .fqtn("db.batched_se_missing")
                      .operationId("op-missing")
                      .databaseName("db")
                      .tableName("batched_se_missing")
                      .build()),
              "http://localhost:" + optimizer.getAddress().getPort(),
              2,
              true,
              ".backup");

      OperationTaskException thrown =
          Assertions.assertThrows(OperationTaskException.class, () -> app.runInner(ops));

      Assertions.assertEquals("All 1 operations in batch failed", thrown.getMessage());
      JsonNode report = optimizerRequests.get("POST /v1/optimizer/operations/op-missing/update");
      Assertions.assertEquals("FAILED", report.get("status").asText());
      Assertions.assertEquals("batched_se_missing", report.get("tableName").asText());
    } finally {
      optimizer.stop(0);
    }
  }

  @Test
  public void batchWithAnExistingAndAMissingTableReportsEachTableAndSucceeds() throws Exception {
    Map<String, JsonNode> optimizerRequests = new ConcurrentHashMap<>();
    HttpServer optimizer = startOptimizer(optimizerRequests);
    try (Operations ops = Operations.withCatalog(getSparkSession(), otelEmitter)) {
      ops.spark().sql("DROP TABLE IF EXISTS db.batched_se_present").show();
      ops.spark().sql("DROP TABLE IF EXISTS db.batched_se_absent").show();
      ops.spark().sql("CREATE TABLE db.batched_se_present (data string)").show();
      ops.spark().sql("INSERT INTO db.batched_se_present VALUES ('v0')").show();
      BatchedSnapshotExpirationSparkApp app =
          new BatchedSnapshotExpirationSparkApp(
              "test-job",
              null,
              otelEmitter,
              Arrays.asList(
                  BatchedSnapshotExpirationSparkApp.BatchEntry.builder()
                      .fqtn("db.batched_se_present")
                      .operationId("op-present")
                      .databaseName("db")
                      .tableName("batched_se_present")
                      .build(),
                  BatchedSnapshotExpirationSparkApp.BatchEntry.builder()
                      .fqtn("db.batched_se_absent")
                      .operationId("op-absent")
                      .databaseName("db")
                      .tableName("batched_se_absent")
                      .build()),
              "http://localhost:" + optimizer.getAddress().getPort(),
              2,
              true,
              ".backup");

      Assertions.assertDoesNotThrow(() -> app.runInner(ops));

      JsonNode presentReport =
          optimizerRequests.get("POST /v1/optimizer/operations/op-present/update");
      Assertions.assertEquals("SUCCESS", presentReport.get("status").asText());
      Assertions.assertEquals("batched_se_present", presentReport.get("tableName").asText());
      JsonNode absentReport =
          optimizerRequests.get("POST /v1/optimizer/operations/op-absent/update");
      Assertions.assertEquals("FAILED", absentReport.get("status").asText());
      Assertions.assertEquals("batched_se_absent", absentReport.get("tableName").asText());
    } finally {
      optimizer.stop(0);
    }
  }

  /**
   * Starts a local optimizer that answers every request and records its body by method and path.
   */
  private static HttpServer startOptimizer(Map<String, JsonNode> requests) throws IOException {
    ObjectMapper json = new ObjectMapper();
    HttpServer optimizer = HttpServer.create(new InetSocketAddress("localhost", 0), 0);
    optimizer.createContext(
        "/",
        exchange -> {
          requests.put(
              exchange.getRequestMethod() + " " + exchange.getRequestURI().getPath(),
              json.readTree(exchange.getRequestBody()));
          byte[] response = "{}".getBytes(StandardCharsets.UTF_8);
          exchange.getResponseHeaders().add("Content-Type", "application/json");
          exchange.sendResponseHeaders(200, response.length);
          exchange.getResponseBody().write(response);
          exchange.close();
        });
    optimizer.start();
    return optimizer;
  }
}
