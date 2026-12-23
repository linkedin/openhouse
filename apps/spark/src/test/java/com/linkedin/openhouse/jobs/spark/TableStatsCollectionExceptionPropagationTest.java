package com.linkedin.openhouse.jobs.spark;

import com.linkedin.openhouse.common.metrics.DefaultOtelConfig;
import com.linkedin.openhouse.common.metrics.OtelEmitter;
import com.linkedin.openhouse.common.stats.model.IcebergTableStats;
import com.linkedin.openhouse.jobs.spark.optimizer.OptimizerServiceClient;
import com.linkedin.openhouse.jobs.util.AppsOtelEmitter;
import com.linkedin.openhouse.jobs.util.TableStatsCollector;
import com.linkedin.openhouse.optimizer.client.model.TableOperationsHistory;
import com.linkedin.openhouse.optimizer.client.model.UpdateOperationRequest;
import java.util.Collections;
import java.util.Optional;
import org.apache.iceberg.Table;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedConstruction;
import org.mockito.Mockito;

/**
 * Unit tests verifying that stats collection exceptions propagate from {@link Operations} to {@link
 * BatchedTableStatsCollectionSparkApp} and {@link TableStatsCollectionSparkApp} with their original
 * cause intact.
 */
public class TableStatsCollectionExceptionPropagationTest {

  private final OtelEmitter otelEmitter =
      new AppsOtelEmitter(Collections.singletonList(DefaultOtelConfig.getOpenTelemetry()));

  @Test
  public void operationsCollectTableStatsPropagatesCollectorException() {
    Operations ops = Mockito.spy(Operations.of(Mockito.mock(SparkSession.class), otelEmitter));
    Mockito.doReturn(Mockito.mock(Table.class)).when(ops).getTable("db.t1");
    RuntimeException original = new RuntimeException("table stats metadata failure");

    try (MockedConstruction<TableStatsCollector> ignored =
        Mockito.mockConstruction(
            TableStatsCollector.class,
            (collector, context) ->
                Mockito.when(collector.collectTableStats()).thenThrow(original))) {
      RuntimeException thrown =
          Assertions.assertThrows(RuntimeException.class, () -> ops.collectTableStats("db.t1"));
      Assertions.assertSame(original, thrown);
    }
  }

  @Test
  public void operationsCollectCommitEventTablePropagatesCollectorException() {
    Operations ops = Mockito.spy(Operations.of(Mockito.mock(SparkSession.class), otelEmitter));
    Mockito.doReturn(Mockito.mock(Table.class)).when(ops).getTable("db.t1");
    RuntimeException original = new RuntimeException("commit events query failure");

    try (MockedConstruction<TableStatsCollector> ignored =
        Mockito.mockConstruction(
            TableStatsCollector.class,
            (collector, context) ->
                Mockito.when(collector.collectCommitEventTable()).thenThrow(original))) {
      RuntimeException thrown =
          Assertions.assertThrows(
              RuntimeException.class, () -> ops.collectCommitEventTable("db.t1"));
      Assertions.assertSame(original, thrown);
    }
  }

  @Test
  public void operationsCollectCommitEventTablePartitionsPropagatesCollectorException() {
    Operations ops = Mockito.spy(Operations.of(Mockito.mock(SparkSession.class), otelEmitter));
    Mockito.doReturn(Mockito.mock(Table.class)).when(ops).getTable("db.t1");
    RuntimeException original = new RuntimeException("partition events query failure");

    try (MockedConstruction<TableStatsCollector> ignored =
        Mockito.mockConstruction(
            TableStatsCollector.class,
            (collector, context) ->
                Mockito.when(collector.collectCommitEventTablePartitions()).thenThrow(original))) {
      RuntimeException thrown =
          Assertions.assertThrows(
              RuntimeException.class, () -> ops.collectCommitEventTablePartitions("db.t1"));
      Assertions.assertSame(original, thrown);
    }
  }

  @Test
  public void operationsCollectCommitEventTablePartitionStatsPropagatesCollectorException() {
    Operations ops = Mockito.spy(Operations.of(Mockito.mock(SparkSession.class), otelEmitter));
    Mockito.doReturn(Mockito.mock(Table.class)).when(ops).getTable("db.t1");
    RuntimeException original = new RuntimeException("partition stats query failure");

    try (MockedConstruction<TableStatsCollector> ignored =
        Mockito.mockConstruction(
            TableStatsCollector.class,
            (collector, context) ->
                Mockito.when(collector.collectCommitEventTablePartitionStats())
                    .thenThrow(original))) {
      RuntimeException thrown =
          Assertions.assertThrows(
              RuntimeException.class, () -> ops.collectCommitEventTablePartitionStats("db.t1"));
      Assertions.assertSame(original, thrown);
    }
  }

  @Test
  public void batchedAppReportsOriginalFailureWhenCollectTableStatsThrows() {
    Operations ops = Mockito.mock(Operations.class);
    Mockito.when(ops.collectTableStats("db.t1"))
        .thenThrow(new IllegalArgumentException("corrupt manifest"));

    StatsCollectionSink sink = Mockito.mock(StatsCollectionSink.class);
    OptimizerServiceClient client = Mockito.mock(OptimizerServiceClient.class);
    Mockito.when(client.updateOperation(Mockito.eq("op-1"), Mockito.any()))
        .thenReturn(Optional.of(new TableOperationsHistory()));

    BatchedTableStatsCollectionSparkApp.BatchEntry entry =
        BatchedTableStatsCollectionSparkApp.BatchEntry.builder()
            .fqtn("db.t1")
            .operationId("op-1")
            .tableUuid("uuid-1")
            .databaseName("db")
            .tableName("t1")
            .build();
    BatchedTableStatsCollectionSparkApp app =
        new BatchedTableStatsCollectionSparkApp(
            "test-job",
            null,
            otelEmitter,
            Collections.singletonList(entry),
            "http://opt",
            1,
            sink) {
          @Override
          protected Optional<OptimizerServiceClient> newOptimizerClient() {
            return Optional.of(client);
          }
        };

    Assertions.assertThrows(RuntimeException.class, () -> app.runInner(ops));

    ArgumentCaptor<UpdateOperationRequest> requestCaptor =
        ArgumentCaptor.forClass(UpdateOperationRequest.class);
    Mockito.verify(client).updateOperation(Mockito.eq("op-1"), requestCaptor.capture());
    Assertions.assertEquals(
        UpdateOperationRequest.StatusEnum.FAILED, requestCaptor.getValue().getStatus());
    Assertions.assertEquals(
        "java.lang.IllegalArgumentException: corrupt manifest",
        requestCaptor.getValue().getFailureReason());
    Mockito.verifyNoInteractions(sink);
  }

  @Test
  public void batchedAppReportsFailureWhenCollectCommitEventTableThrows() {
    Operations ops = Mockito.mock(Operations.class);
    IcebergTableStats stats = IcebergTableStats.builder().build();
    Mockito.when(ops.collectTableStats("db.t1")).thenReturn(stats);
    Mockito.when(ops.collectCommitEventTable("db.t1"))
        .thenThrow(new RuntimeException("commit events failed"));

    StatsCollectionSink sink = Mockito.mock(StatsCollectionSink.class);
    OptimizerServiceClient client = Mockito.mock(OptimizerServiceClient.class);
    Mockito.when(client.updateOperation(Mockito.eq("op-1"), Mockito.any()))
        .thenReturn(Optional.of(new TableOperationsHistory()));

    BatchedTableStatsCollectionSparkApp.BatchEntry entry =
        BatchedTableStatsCollectionSparkApp.BatchEntry.builder()
            .fqtn("db.t1")
            .operationId("op-1")
            .tableUuid("uuid-1")
            .databaseName("db")
            .tableName("t1")
            .build();
    BatchedTableStatsCollectionSparkApp app =
        new BatchedTableStatsCollectionSparkApp(
            "test-job",
            null,
            otelEmitter,
            Collections.singletonList(entry),
            "http://opt",
            1,
            sink) {
          @Override
          protected Optional<OptimizerServiceClient> newOptimizerClient() {
            return Optional.of(client);
          }
        };

    Assertions.assertThrows(RuntimeException.class, () -> app.runInner(ops));

    ArgumentCaptor<UpdateOperationRequest> requestCaptor =
        ArgumentCaptor.forClass(UpdateOperationRequest.class);
    Mockito.verify(client).updateOperation(Mockito.eq("op-1"), requestCaptor.capture());
    Assertions.assertEquals(
        UpdateOperationRequest.StatusEnum.FAILED, requestCaptor.getValue().getStatus());
    Assertions.assertEquals(
        "java.lang.RuntimeException: commit events failed",
        requestCaptor.getValue().getFailureReason());
  }

  @Test
  public void batchedAppReportsFailureWhenCollectCommitEventTablePartitionsThrows() {
    Operations ops = Mockito.mock(Operations.class);
    IcebergTableStats stats = IcebergTableStats.builder().build();
    Mockito.when(ops.collectTableStats("db.t1")).thenReturn(stats);
    Mockito.when(ops.collectCommitEventTable("db.t1")).thenReturn(Collections.emptyList());
    Mockito.when(ops.collectCommitEventTablePartitions("db.t1"))
        .thenThrow(new RuntimeException("partition events failed"));

    StatsCollectionSink sink = Mockito.mock(StatsCollectionSink.class);
    OptimizerServiceClient client = Mockito.mock(OptimizerServiceClient.class);
    Mockito.when(client.updateOperation(Mockito.eq("op-1"), Mockito.any()))
        .thenReturn(Optional.of(new TableOperationsHistory()));

    BatchedTableStatsCollectionSparkApp.BatchEntry entry =
        BatchedTableStatsCollectionSparkApp.BatchEntry.builder()
            .fqtn("db.t1")
            .operationId("op-1")
            .tableUuid("uuid-1")
            .databaseName("db")
            .tableName("t1")
            .build();
    BatchedTableStatsCollectionSparkApp app =
        new BatchedTableStatsCollectionSparkApp(
            "test-job",
            null,
            otelEmitter,
            Collections.singletonList(entry),
            "http://opt",
            1,
            sink) {
          @Override
          protected Optional<OptimizerServiceClient> newOptimizerClient() {
            return Optional.of(client);
          }
        };

    Assertions.assertThrows(RuntimeException.class, () -> app.runInner(ops));

    ArgumentCaptor<UpdateOperationRequest> requestCaptor =
        ArgumentCaptor.forClass(UpdateOperationRequest.class);
    Mockito.verify(client).updateOperation(Mockito.eq("op-1"), requestCaptor.capture());
    Assertions.assertEquals(
        UpdateOperationRequest.StatusEnum.FAILED, requestCaptor.getValue().getStatus());
    Assertions.assertEquals(
        "java.lang.RuntimeException: partition events failed",
        requestCaptor.getValue().getFailureReason());
  }

  @Test
  public void batchedAppReportsFailureWhenCollectCommitEventTablePartitionStatsThrows() {
    Operations ops = Mockito.mock(Operations.class);
    IcebergTableStats stats = IcebergTableStats.builder().build();
    Mockito.when(ops.collectTableStats("db.t1")).thenReturn(stats);
    Mockito.when(ops.collectCommitEventTable("db.t1")).thenReturn(Collections.emptyList());
    Mockito.when(ops.collectCommitEventTablePartitions("db.t1"))
        .thenReturn(Collections.emptyList());
    Mockito.when(ops.collectCommitEventTablePartitionStats("db.t1"))
        .thenThrow(new RuntimeException("partition stats failed"));

    StatsCollectionSink sink = Mockito.mock(StatsCollectionSink.class);
    OptimizerServiceClient client = Mockito.mock(OptimizerServiceClient.class);
    Mockito.when(client.updateOperation(Mockito.eq("op-1"), Mockito.any()))
        .thenReturn(Optional.of(new TableOperationsHistory()));

    BatchedTableStatsCollectionSparkApp.BatchEntry entry =
        BatchedTableStatsCollectionSparkApp.BatchEntry.builder()
            .fqtn("db.t1")
            .operationId("op-1")
            .tableUuid("uuid-1")
            .databaseName("db")
            .tableName("t1")
            .build();
    BatchedTableStatsCollectionSparkApp app =
        new BatchedTableStatsCollectionSparkApp(
            "test-job",
            null,
            otelEmitter,
            Collections.singletonList(entry),
            "http://opt",
            1,
            sink) {
          @Override
          protected Optional<OptimizerServiceClient> newOptimizerClient() {
            return Optional.of(client);
          }
        };

    Assertions.assertThrows(RuntimeException.class, () -> app.runInner(ops));

    ArgumentCaptor<UpdateOperationRequest> requestCaptor =
        ArgumentCaptor.forClass(UpdateOperationRequest.class);
    Mockito.verify(client).updateOperation(Mockito.eq("op-1"), requestCaptor.capture());
    Assertions.assertEquals(
        UpdateOperationRequest.StatusEnum.FAILED, requestCaptor.getValue().getStatus());
    Assertions.assertEquals(
        "java.lang.RuntimeException: partition stats failed",
        requestCaptor.getValue().getFailureReason());
  }

  @Test
  public void singleTableAppPropagatesCollectionException() {
    Operations ops = Mockito.mock(Operations.class);
    RuntimeException original = new RuntimeException("table stats failure");
    Mockito.when(ops.collectTableStats("db.t1")).thenThrow(original);

    TableStatsCollectionSparkApp app =
        new TableStatsCollectionSparkApp("test-job", null, "db.t1", otelEmitter);

    RuntimeException thrown =
        Assertions.assertThrows(RuntimeException.class, () -> app.runInner(ops));
    Assertions.assertSame(original, thrown);
  }
}
