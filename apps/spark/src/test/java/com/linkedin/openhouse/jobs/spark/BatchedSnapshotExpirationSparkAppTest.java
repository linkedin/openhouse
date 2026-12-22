package com.linkedin.openhouse.jobs.spark;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.linkedin.openhouse.common.metrics.DefaultOtelConfig;
import com.linkedin.openhouse.common.metrics.OtelEmitter;
import com.linkedin.openhouse.jobs.exception.OperationTaskException;
import com.linkedin.openhouse.jobs.util.AppsOtelEmitter;
import com.linkedin.openhouse.tablestest.OpenHouseSparkITest;
import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collections;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.Table;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

/**
 * Local integration tests for {@link BatchedSnapshotExpirationSparkApp} against a real local Spark
 * session and catalog.
 */
public class BatchedSnapshotExpirationSparkAppTest extends OpenHouseSparkITest {
  private final OtelEmitter otelEmitter =
      new AppsOtelEmitter(Arrays.asList(DefaultOtelConfig.getOpenTelemetry()));

  @Test
  public void tableWithDeletedDataIsExpiredAndAppendOnlyTableIsLeftUnchanged() throws Exception {
    ObjectMapper json = new ObjectMapper();
    Map<String, JsonNode> optimizerRequests = new ConcurrentHashMap<>();
    HttpServer optimizer = HttpServer.create(new InetSocketAddress("localhost", 0), 0);
    optimizer.createContext(
        "/",
        exchange -> {
          optimizerRequests.put(
              exchange.getRequestMethod() + " " + exchange.getRequestURI().getPath(),
              json.readTree(exchange.getRequestBody()));
          byte[] response = "{}".getBytes(StandardCharsets.UTF_8);
          exchange.getResponseHeaders().add("Content-Type", "application/json");
          exchange.sendResponseHeaders(200, response.length);
          exchange.getResponseBody().write(response);
          exchange.close();
        });
    optimizer.start();

    try (Operations ops = Operations.withCatalog(getSparkSession(), otelEmitter)) {
      ops.spark().sql("DROP TABLE IF EXISTS db.batched_se_due").show();
      ops.spark().sql("CREATE TABLE db.batched_se_due (data string)").show();
      // Keeping two versions makes the first snapshot, which still sees the deleted row, removable.
      ops.spark().sql("ALTER TABLE db.batched_se_due SET POLICY (HISTORY VERSIONS=2)").show();
      ops.spark().sql("INSERT INTO db.batched_se_due VALUES ('v0')").show();
      ops.spark().sql("INSERT INTO db.batched_se_due VALUES ('v1')").show();
      Table dueTable = ops.getTable("db.batched_se_due");
      long beforeDeleteSnapshotId = dueTable.currentSnapshot().snapshotId();
      ops.spark().sql("DELETE FROM db.batched_se_due WHERE data = 'v0'").show();
      dueTable.refresh();
      dueTable.manageSnapshots().createTag("stale", beforeDeleteSnapshotId).commit();
      dueTable.manageSnapshots().setMaxRefAgeMs("stale", 1).commit();
      // An append-only table with an equally stale tag has no deleted data to expose.
      ops.spark().sql("DROP TABLE IF EXISTS db.batched_se_dormant").show();
      ops.spark().sql("CREATE TABLE db.batched_se_dormant (data string)").show();
      ops.spark().sql("INSERT INTO db.batched_se_dormant VALUES ('v0')").show();
      ops.spark().sql("INSERT INTO db.batched_se_dormant VALUES ('v1')").show();
      Table dormantTable = ops.getTable("db.batched_se_dormant");
      dormantTable
          .manageSnapshots()
          .createTag("stale", dormantTable.history().get(0).snapshotId())
          .commit();
      dormantTable.manageSnapshots().setMaxRefAgeMs("stale", 1).commit();
      dormantTable.refresh();
      String dormantMetadataBefore =
          ((HasTableOperations) dormantTable).operations().current().metadataFileLocation();
      Thread.sleep(5);

      Assertions.assertTrue(
          BatchedSnapshotExpirationSparkApp.assess(dueTable).getExpirableSince().isPresent());
      Assertions.assertFalse(
          BatchedSnapshotExpirationSparkApp.assess(dormantTable).getExpirableSince().isPresent());

      new BatchedSnapshotExpirationSparkApp(
              "test-job",
              null,
              otelEmitter,
              Arrays.asList(
                  BatchedSnapshotExpirationSparkApp.BatchEntry.builder()
                      .fqtn("db.batched_se_due")
                      .operationId(Optional.of("op-due"))
                      .tableUuid(Optional.empty())
                      .databaseName("db")
                      .tableName("batched_se_due")
                      .build(),
                  BatchedSnapshotExpirationSparkApp.BatchEntry.builder()
                      .fqtn("db.batched_se_dormant")
                      .operationId(Optional.of("op-dormant"))
                      .tableUuid(Optional.empty())
                      .databaseName("db")
                      .tableName("batched_se_dormant")
                      .build()),
              Optional.of("http://localhost:" + optimizer.getAddress().getPort()),
              2,
              true,
              ".backup")
          .runInner(ops);

      dueTable.refresh();
      dormantTable.refresh();
      Assertions.assertFalse(dueTable.refs().containsKey("stale"));
      Assertions.assertFalse(
          BatchedSnapshotExpirationSparkApp.assess(dueTable).getExpirableSince().isPresent());
      Assertions.assertEquals(
          dormantMetadataBefore,
          ((HasTableOperations) dormantTable).operations().current().metadataFileLocation());

      JsonNode dueAssessment =
          optimizerRequests.get(
              "PUT /v1/optimizer/snapshot-expiration/"
                  + dueTable.properties().get("openhouse.tableUUID"));
      Assertions.assertEquals("batched_se_due", dueAssessment.get("tableName").asText());
      Assertions.assertFalse(dueAssessment.get("snapshotExpiration").hasNonNull("expirableSince"));
      JsonNode dormantAssessment =
          optimizerRequests.get(
              "PUT /v1/optimizer/snapshot-expiration/"
                  + dormantTable.properties().get("openhouse.tableUUID"));
      Assertions.assertEquals("batched_se_dormant", dormantAssessment.get("tableName").asText());
      Assertions.assertFalse(
          dormantAssessment.get("snapshotExpiration").hasNonNull("expirableSince"));
      Assertions.assertEquals(
          "SUCCESS",
          optimizerRequests
              .get("POST /v1/optimizer/operations/op-due/update")
              .get("status")
              .asText());
      Assertions.assertEquals(
          "SUCCESS",
          optimizerRequests
              .get("POST /v1/optimizer/operations/op-dormant/update")
              .get("status")
              .asText());
    } finally {
      optimizer.stop(0);
    }
  }

  @Test
  public void batchWhereEveryTableFailsThrows() throws Exception {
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
                      .operationId(Optional.of("op-missing"))
                      .tableUuid(Optional.empty())
                      .databaseName("db")
                      .tableName("batched_se_missing")
                      .build()),
              Optional.empty(),
              2,
              true,
              ".backup");

      OperationTaskException thrown =
          Assertions.assertThrows(OperationTaskException.class, () -> app.runInner(ops));
      Assertions.assertEquals("All 1 operations in batch failed", thrown.getMessage());
    }
  }
}
