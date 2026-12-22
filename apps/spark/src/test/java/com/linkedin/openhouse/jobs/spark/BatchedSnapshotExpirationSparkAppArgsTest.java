package com.linkedin.openhouse.jobs.spark;

import com.linkedin.openhouse.common.metrics.DefaultOtelConfig;
import com.linkedin.openhouse.jobs.util.AppsOtelEmitter;
import java.util.Collections;
import java.util.List;
import org.apache.commons.cli.ParseException;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

/**
 * Parsing of the arguments the optimizer scheduler launches the batched snapshot expiration with.
 */
public class BatchedSnapshotExpirationSparkAppArgsTest {

  @Test
  public void buildEntriesPairsEachTableWithTheOperationIdAtTheSamePosition() throws Exception {
    List<BatchedSnapshotExpirationSparkApp.BatchEntry> entries =
        BatchedSnapshotExpirationSparkApp.buildEntries("db.a,db.b", "op-a,op-b");

    Assertions.assertEquals(2, entries.size());
    Assertions.assertEquals("db.a", entries.get(0).getFqtn());
    Assertions.assertEquals("db", entries.get(0).getDatabaseName());
    Assertions.assertEquals("a", entries.get(0).getTableName());
    Assertions.assertEquals("op-a", entries.get(0).getOperationId());
    Assertions.assertEquals("db.b", entries.get(1).getFqtn());
    Assertions.assertEquals("db", entries.get(1).getDatabaseName());
    Assertions.assertEquals("b", entries.get(1).getTableName());
    Assertions.assertEquals("op-b", entries.get(1).getOperationId());
  }

  @Test
  public void buildEntriesWithoutOperationIdsThrowsParseException() {
    ParseException thrown =
        Assertions.assertThrows(
            ParseException.class,
            () -> BatchedSnapshotExpirationSparkApp.buildEntries("db.a,db.b", null));

    Assertions.assertEquals(
        "--operationIds is required and must be non-empty", thrown.getMessage());
  }

  @Test
  public void createAppWithoutResultsEndpointThrowsParseException() {
    ParseException thrown =
        Assertions.assertThrows(
            ParseException.class,
            () ->
                BatchedSnapshotExpirationSparkApp.createApp(
                    new String[] {"--tableNames", "db.a", "--operationIds", "op-a"},
                    new AppsOtelEmitter(
                        Collections.singletonList(DefaultOtelConfig.getOpenTelemetry()))));

    Assertions.assertEquals("--resultsEndpoint is required", thrown.getMessage());
  }
}
