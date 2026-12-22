package com.linkedin.openhouse.optimizer.analyzer;

import com.linkedin.openhouse.common.metrics.DefaultOtelConfig;
import com.linkedin.openhouse.common.metrics.OtelEmitter;
import com.linkedin.openhouse.jobs.spark.Operations;
import com.linkedin.openhouse.jobs.util.AppsOtelEmitter;
import com.linkedin.openhouse.optimizer.model.TableStatsDto;
import com.linkedin.openhouse.tablestest.OpenHouseSparkITest;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.Collections;
import java.util.Optional;
import java.util.stream.Collectors;
import java.util.stream.StreamSupport;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

/**
 * Checks {@link SnapshotExpirationAssessment} against the Iceberg snapshot removal the snapshot
 * expiration job runs, on a real table. The test sits in the analyzer's package because the
 * assessment is package-private.
 */
public class SnapshotExpirationAssessmentIcebergRemovalTest extends OpenHouseSparkITest {
  private final OtelEmitter otelEmitter =
      new AppsOtelEmitter(Collections.singletonList(DefaultOtelConfig.getOpenTelemetry()));

  @Test
  public void jobRemovesExactlyTheSnapshotsTheAssessmentReportsRemovable() throws Exception {
    try (Operations ops = Operations.withCatalog(getSparkSession(), otelEmitter)) {
      ops.spark().sql("DROP TABLE IF EXISTS db.se_assessment_removal").show();
      ops.spark().sql("CREATE TABLE db.se_assessment_removal (data string)").show();
      ops.spark()
          .sql("ALTER TABLE db.se_assessment_removal SET POLICY (HISTORY VERSIONS=2)")
          .show();
      ops.spark().sql("INSERT INTO db.se_assessment_removal VALUES ('v0')").show();
      Table table = ops.getTable("db.se_assessment_removal");
      Snapshot firstInsert = table.currentSnapshot();
      ops.spark().sql("INSERT INTO db.se_assessment_removal VALUES ('v1')").show();
      table.refresh();
      Snapshot secondInsert = table.currentSnapshot();
      ops.spark().sql("DELETE FROM db.se_assessment_removal WHERE data = 'v0'").show();
      table.refresh();
      Snapshot delete = table.currentSnapshot();
      Assertions.assertEquals(
          Arrays.asList(firstInsert.snapshotId(), secondInsert.snapshotId(), delete.snapshotId()),
          StreamSupport.stream(table.snapshots().spliterator(), false)
              .map(Snapshot::snapshotId)
              .collect(Collectors.toList()));

      // Both inserts hold the deleted row. The policy keeps two versions, so the first insert
      // became removable when the delete committed, and the second becomes removable when it is
      // older than the three days the job keeps without an age policy.
      SnapshotExpirationAssessment before =
          SnapshotExpirationAssessment.assess(statsOf(table), Instant.now());
      Assertions.assertEquals(
          Optional.of(Instant.ofEpochMilli(delete.timestampMillis())), before.getExpirableSince());
      Assertions.assertEquals(
          Optional.of(
              Instant.ofEpochMilli(secondInsert.timestampMillis()).plus(Duration.ofDays(3))),
          before.getNextDueAt());

      // The arguments the batched job passes for this policy: three days and two versions.
      ops.expireSnapshots(table, 3, "DAYS", 2, true, ".backup");
      table.refresh();

      Assertions.assertEquals(
          Arrays.asList(secondInsert.snapshotId(), delete.snapshotId()),
          StreamSupport.stream(table.snapshots().spliterator(), false)
              .map(Snapshot::snapshotId)
              .collect(Collectors.toList()));
      SnapshotExpirationAssessment after =
          SnapshotExpirationAssessment.assess(statsOf(table), Instant.now());
      Assertions.assertEquals(Optional.empty(), after.getExpirableSince());
      Assertions.assertEquals(
          Optional.of(
              Instant.ofEpochMilli(secondInsert.timestampMillis()).plus(Duration.ofDays(3))),
          after.getNextDueAt());
    }
  }

  /**
   * The table's properties, snapshots and refs as the catalog publishes them with a commit. Iceberg
   * omits a zero count from a snapshot summary.
   */
  private static TableStatsDto statsOf(Table table) {
    return TableStatsDto.builder()
        .tableProperties(table.properties())
        .snapshots(
            StreamSupport.stream(table.snapshots().spliterator(), false)
                .map(
                    snapshot ->
                        TableStatsDto.Snapshot.builder()
                            .snapshotId(snapshot.snapshotId())
                            .parentId(Optional.ofNullable(snapshot.parentId()))
                            .committedAt(Instant.ofEpochMilli(snapshot.timestampMillis()))
                            .operation(Optional.ofNullable(snapshot.operation()))
                            .addedDataFiles(
                                Long.parseLong(
                                    snapshot.summary().getOrDefault("added-data-files", "0")))
                            .deletedDataFiles(
                                Long.parseLong(
                                    snapshot.summary().getOrDefault("deleted-data-files", "0")))
                            .addedRecords(
                                Long.parseLong(
                                    snapshot.summary().getOrDefault("added-records", "0")))
                            .deletedRecords(
                                Long.parseLong(
                                    snapshot.summary().getOrDefault("deleted-records", "0")))
                            .addedDeleteFiles(
                                Long.parseLong(
                                    snapshot.summary().getOrDefault("added-delete-files", "0")))
                            .removedDeleteFiles(
                                Long.parseLong(
                                    snapshot.summary().getOrDefault("removed-delete-files", "0")))
                            .build())
                .collect(Collectors.toList()))
        .refs(
            table.refs().entrySet().stream()
                .map(
                    ref ->
                        TableStatsDto.SnapshotRef.builder()
                            .name(ref.getKey())
                            .snapshotId(ref.getValue().snapshotId())
                            .branch(ref.getValue().isBranch())
                            .maxRefAgeMillis(Optional.ofNullable(ref.getValue().maxRefAgeMs()))
                            .maxSnapshotAgeMillis(
                                Optional.ofNullable(ref.getValue().maxSnapshotAgeMs()))
                            .minSnapshotsToKeep(
                                Optional.ofNullable(ref.getValue().minSnapshotsToKeep()))
                            .build())
                .collect(Collectors.toList()))
        .build();
  }
}
