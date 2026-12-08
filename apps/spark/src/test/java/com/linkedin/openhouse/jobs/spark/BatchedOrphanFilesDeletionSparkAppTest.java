package com.linkedin.openhouse.jobs.spark;

import com.linkedin.openhouse.common.metrics.DefaultOtelConfig;
import com.linkedin.openhouse.common.metrics.OtelEmitter;
import com.linkedin.openhouse.jobs.spark.optimizer.OptimizerServiceClient;
import com.linkedin.openhouse.jobs.util.AppsOtelEmitter;
import com.linkedin.openhouse.optimizer.client.model.OperationObservation;
import com.linkedin.openhouse.optimizer.client.model.TableOperationsHistory;
import com.linkedin.openhouse.optimizer.client.model.UpdateOperationRequest;
import com.linkedin.openhouse.tablestest.OpenHouseSparkITest;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

/**
 * Local integration test for {@link BatchedOrphanFilesDeletionSparkApp} verifying that clean
 * success callbacks carry {@code overdue_time=0 MS} and {@code overdue_bytes=0 BYTES} observations
 * while failed table callbacks omit observations.
 */
public class BatchedOrphanFilesDeletionSparkAppTest extends OpenHouseSparkITest {
  private final OtelEmitter otelEmitter =
      new AppsOtelEmitter(Arrays.asList(DefaultOtelConfig.getOpenTelemetry()));

  @Test
  public void testBatchedOfd_reportsObservationsOnSuccessAndOmitsOnFailure() throws Exception {
    final String healthy = "db.batched_ofd_obs_ok";
    final String missing = "db.batched_ofd_obs_missing";

    try (Operations ops = Operations.withCatalog(getSparkSession(), otelEmitter)) {
      ops.spark().sql(String.format("DROP TABLE IF EXISTS %s", healthy)).show();
      ops.spark().sql(String.format("CREATE TABLE %s (data string)", healthy)).show();
      ops.spark().sql(String.format("INSERT INTO %s VALUES ('v1')", healthy)).show();
      ops.spark().sql(String.format("DROP TABLE IF EXISTS %s", missing)).show();

      Map<String, UpdateOperationRequest> reported = new ConcurrentHashMap<>();
      OptimizerServiceClient mockClient = Mockito.mock(OptimizerServiceClient.class);
      Mockito.when(mockClient.updateOperation(Mockito.anyString(), Mockito.any()))
          .thenAnswer(
              inv -> {
                reported.put(inv.getArgument(0), inv.getArgument(1));
                return Optional.of(new TableOperationsHistory());
              });

      List<BatchedOrphanFilesDeletionSparkApp.BatchEntry> batch =
          Arrays.asList(
              BatchedOrphanFilesDeletionSparkApp.BatchEntry.builder()
                  .fqtn(healthy)
                  .operationId("op-ofd-ok")
                  .tableUuid("uuid-ofd-ok")
                  .databaseName("db")
                  .tableName("batched_ofd_obs_ok")
                  .build(),
              BatchedOrphanFilesDeletionSparkApp.BatchEntry.builder()
                  .fqtn(missing)
                  .operationId("op-ofd-missing")
                  .tableUuid("uuid-ofd-missing")
                  .databaseName("db")
                  .tableName("batched_ofd_obs_missing")
                  .build());

      BatchedOrphanFilesDeletionSparkApp app =
          new BatchedOrphanFilesDeletionSparkApp(
              "test-ofd-job",
              null,
              otelEmitter,
              batch,
              null,
              2,
              259200L,
              ".backup",
              2,
              true,
              1000) {
            @Override
            protected Optional<OptimizerServiceClient> newOptimizerClient() {
              return Optional.of(mockClient);
            }
          };
      app.runInner(ops);

      UpdateOperationRequest okReq = reported.get("op-ofd-ok");
      Assertions.assertNotNull(okReq);
      Assertions.assertEquals(UpdateOperationRequest.StatusEnum.SUCCESS, okReq.getStatus());
      Assertions.assertNotNull(okReq.getObservations());
      Map<String, OperationObservation> byMetric =
          okReq.getObservations().stream()
              .collect(Collectors.toMap(OperationObservation::getMetric, o -> o));
      Assertions.assertEquals(2, byMetric.size());
      Assertions.assertEquals(0.0, byMetric.get("overdue_time").getValue());
      Assertions.assertEquals(
          OperationObservation.UnitEnum.MS, byMetric.get("overdue_time").getUnit());
      Assertions.assertEquals(0.0, byMetric.get("overdue_bytes").getValue());
      Assertions.assertEquals(
          OperationObservation.UnitEnum.BYTES, byMetric.get("overdue_bytes").getUnit());

      UpdateOperationRequest failReq = reported.get("op-ofd-missing");
      Assertions.assertNotNull(failReq);
      Assertions.assertEquals(UpdateOperationRequest.StatusEnum.FAILED, failReq.getStatus());
      Assertions.assertNull(failReq.getObservations());
    }
  }
}
