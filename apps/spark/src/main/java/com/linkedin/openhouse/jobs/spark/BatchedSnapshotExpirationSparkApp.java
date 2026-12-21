package com.linkedin.openhouse.jobs.spark;

import com.linkedin.openhouse.common.metrics.DefaultOtelConfig;
import com.linkedin.openhouse.common.metrics.OtelEmitter;
import com.linkedin.openhouse.jobs.spark.BatchedOrphanFilesDeletionSparkApp.BatchEntry;
import com.linkedin.openhouse.jobs.spark.optimizer.OptimizerServiceClient;
import com.linkedin.openhouse.jobs.spark.state.StateManager;
import com.linkedin.openhouse.jobs.util.AppsOtelEmitter;
import com.linkedin.openhouse.optimizer.client.model.RecordSnapshotExpirationRequest;
import com.linkedin.openhouse.optimizer.client.model.SnapshotExpiration;
import com.linkedin.openhouse.optimizer.client.model.UpdateOperationRequest;
import com.linkedin.openhouse.optimizer.expiration.SnapshotExpirationAssessment;
import com.linkedin.openhouse.optimizer.expiration.SnapshotExpirationPolicy;
import com.linkedin.openhouse.optimizer.expiration.TableSnapshots;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.stream.Collectors;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.cli.CommandLine;
import org.apache.commons.cli.Option;
import org.apache.iceberg.DataOperations;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotRef;
import org.apache.iceberg.SnapshotSummary;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableProperties;

/**
 * Batched snapshot expiration Spark app. One Spark job expires snapshots for the tables the
 * optimizer scheduler packed into a batch, each on a worker thread, and reports each table's
 * outcome independently.
 *
 * <p>For each table the job first reassesses the current snapshot list. A table with nothing
 * removable is reported as a success without expiring anything, so an outdated queue entry does no
 * work. Otherwise the job expires with the table's own history policy, exactly as the single-table
 * {@link SnapshotsExpirationSparkApp} does, and sets OpenHouse's 7-day branch and tag age first on
 * a table that lacks it, so stale branches and tags go in the same run. After expiring it reports
 * the table's fresh assessment, so the optimizer learns what remains even when nothing changed.
 *
 * <p>Example invocation:
 *
 * <pre>{@code
 * com.linkedin.openhouse.jobs.spark.BatchedSnapshotExpirationSparkApp \
 *   --tableNames db.t1,db.t2 --operationIds op-1,op-2 --tableUuids uuid-1,uuid-2 \
 *   --resultsEndpoint http://optimizer.svc:8080 --deleteFiles --backupDir .backup
 * }</pre>
 */
@Slf4j
public class BatchedSnapshotExpirationSparkApp extends BaseSparkApp {

  /** Canonical OpenHouse property holding the stable table UUID. */
  static final String TABLE_UUID_PROPERTY = "openhouse.tableUUID";

  private final List<BatchEntry> entries;
  private final String resultsEndpoint;
  private final int driverParallelism;
  private final boolean deleteFiles;
  private final String backupDir;

  public BatchedSnapshotExpirationSparkApp(
      String jobId,
      StateManager stateManager,
      OtelEmitter otelEmitter,
      List<BatchEntry> entries,
      String resultsEndpoint,
      int driverParallelism,
      boolean deleteFiles,
      String backupDir) {
    super(jobId, stateManager, otelEmitter);
    this.entries = entries;
    this.resultsEndpoint = resultsEndpoint;
    this.driverParallelism = Math.max(1, driverParallelism);
    this.deleteFiles = deleteFiles;
    this.backupDir = backupDir;
  }

  @Override
  protected void runInner(Operations ops) {
    log.info(
        "Batched snapshot expiration start: entries={} driverParallelism={} deleteFiles={}",
        entries.size(),
        driverParallelism,
        deleteFiles);
    Optional<OptimizerServiceClient> client =
        Optional.ofNullable(resultsEndpoint).map(OptimizerServiceClient::new);
    ExecutorService pool = Executors.newFixedThreadPool(driverParallelism);
    long succeeded;
    try {
      List<Future<Boolean>> outcomes =
          entries.stream()
              .map(entry -> pool.submit(() -> expire(ops, entry, client)))
              .collect(Collectors.toList());
      succeeded = outcomes.stream().filter(BatchedSnapshotExpirationSparkApp::succeeded).count();
    } finally {
      pool.shutdown();
    }
    log.info(
        "Batched snapshot expiration finished: total={} succeeded={}", entries.size(), succeeded);
    if (succeeded == 0 && !entries.isEmpty()) {
      throw new RuntimeException(
          String.format("All %d operations in batch failed", entries.size()));
    }
  }

  private static boolean succeeded(Future<Boolean> outcome) {
    try {
      return Boolean.TRUE.equals(outcome.get());
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      return false;
    } catch (ExecutionException e) {
      log.error("Snapshot expiration worker failed outside its own handling", e.getCause());
      return false;
    }
  }

  /** Expires one table if it has removable work and reports the outcome; never throws. */
  private boolean expire(
      Operations ops, BatchEntry entry, Optional<OptimizerServiceClient> client) {
    String fqtn = entry.getFqtn();
    TableOperationResult result;
    try {
      Table table = ops.getTable(fqtn);
      boolean due = assess(table).getExpirableSince().isPresent();
      if (due) {
        setDefaultMaxRefAge(table);
        SnapshotExpirationPolicy policy =
            SnapshotExpirationPolicy.fromTableProperties(table.properties());
        ops.expireSnapshots(
            table,
            Math.toIntExact(policy.getMaxSnapshotAge().toHours()),
            "HOUR",
            policy.getMaxVersions(),
            deleteFiles,
            backupDir);
        table.refresh();
      }
      log.info("Snapshot expiration success: fqtn={} expired={}", fqtn, due);
      reportAssessment(
          entry,
          entry.getTableUuid().orElse(table.properties().get(TABLE_UUID_PROPERTY)),
          assess(table),
          client);
      result = TableOperationResult.success();
    } catch (Throwable t) {
      log.error("Snapshot expiration failed: fqtn={}", fqtn, t);
      result = TableOperationResult.failure(t);
    }
    reportResult(entry, result, client);
    return result.isSuccess();
  }

  /**
   * Sets OpenHouse's branch and tag age on a table that has none. Iceberg reads the age from the
   * table when it plans expiration, and treats a missing one as unlimited.
   */
  private static void setDefaultMaxRefAge(Table table) {
    if (!table.properties().containsKey(TableProperties.MAX_REF_AGE_MS)) {
      table
          .updateProperties()
          .set(
              TableProperties.MAX_REF_AGE_MS,
              String.valueOf(SnapshotExpirationPolicy.DEFAULT_MAX_REF_AGE.toMillis()))
          .commit();
      table.refresh();
    }
  }

  static SnapshotExpirationAssessment assess(Table table) {
    return SnapshotExpirationAssessment.assess(tableSnapshots(table), Instant.now());
  }

  /** The table's snapshots, branches, tags and properties, as the assessment reads them. */
  static TableSnapshots tableSnapshots(Table table) {
    TableMetadata metadata = ((HasTableOperations) table).operations().current();
    return TableSnapshots.builder()
        .metadataUpdatedAt(Instant.ofEpochMilli(metadata.lastUpdatedMillis()))
        .snapshots(
            metadata.snapshots().stream()
                .map(
                    snapshot ->
                        TableSnapshots.Snapshot.builder()
                            .snapshotId(snapshot.snapshotId())
                            .parentSnapshotId(snapshot.parentId())
                            .createdAt(Instant.ofEpochMilli(snapshot.timestampMillis()))
                            .removedData(removedData(snapshot))
                            .build())
                .collect(Collectors.toList()))
        .references(
            metadata.refs().entrySet().stream()
                .map(reference -> reference(reference.getKey(), reference.getValue()))
                .collect(Collectors.toList()))
        .properties(metadata.properties())
        .build();
  }

  private static TableSnapshots.Reference reference(String name, SnapshotRef reference) {
    return TableSnapshots.Reference.builder()
        .name(name)
        .snapshotId(reference.snapshotId())
        .branch(reference.isBranch())
        .maxRefAgeMillis(reference.maxRefAgeMs())
        .minSnapshotsToKeep(reference.minSnapshotsToKeep())
        .build();
  }

  /** A delete, or any commit that removed data files or rows. */
  private static boolean removedData(Snapshot snapshot) {
    Map<String, String> summary =
        snapshot.summary() == null ? Collections.emptyMap() : snapshot.summary();
    return DataOperations.DELETE.equals(snapshot.operation())
        || positive(summary.get(SnapshotSummary.DELETED_FILES_PROP))
        || positive(summary.get(SnapshotSummary.DELETED_RECORDS_PROP));
  }

  private static boolean positive(String count) {
    try {
      return count != null && Long.parseLong(count.trim()) > 0;
    } catch (NumberFormatException malformed) {
      return false;
    }
  }

  /** Records the fresh assessment; a failed report is logged, and the next commit reports again. */
  private void reportAssessment(
      BatchEntry entry,
      String tableUuid,
      SnapshotExpirationAssessment assessment,
      Optional<OptimizerServiceClient> client) {
    if (!client.isPresent() || tableUuid == null) {
      return;
    }
    try {
      SnapshotExpiration body = toApi(assessment);
      client
          .get()
          .recordSnapshotExpiration(
              tableUuid,
              new RecordSnapshotExpirationRequest()
                  .databaseName(entry.getDatabaseName())
                  .tableName(entry.getTableName())
                  .snapshotExpiration(body));
    } catch (Throwable t) {
      log.error("Failed to report snapshot expiration assessment: fqtn={}", entry.getFqtn(), t);
    }
  }

  /** The assessment as the optimizer API carries it. */
  static SnapshotExpiration toApi(SnapshotExpirationAssessment assessment) {
    return new SnapshotExpiration()
        .metadataUpdatedAt(utc(assessment.getMetadataUpdatedAt()))
        .assessedAt(utc(assessment.getAssessedAt()))
        .expirableSince(
            assessment.getExpirableSince().map(BatchedSnapshotExpirationSparkApp::utc).orElse(null))
        .nextDueAt(
            assessment.getNextDueAt().map(BatchedSnapshotExpirationSparkApp::utc).orElse(null))
        .retainedDeletes(assessment.isRetainedDeletes());
  }

  private static OffsetDateTime utc(Instant instant) {
    return instant.atOffset(ZoneOffset.UTC);
  }

  /** Records the outcome; a failed report leaves the operation for the in-flight timeout. */
  private void reportResult(
      BatchEntry entry, TableOperationResult result, Optional<OptimizerServiceClient> client) {
    if (!client.isPresent()) {
      return;
    }
    try {
      UpdateOperationRequest body =
          new UpdateOperationRequest()
              .operationId(entry.getOperationId().orElse(null))
              .status(
                  result.isSuccess()
                      ? UpdateOperationRequest.StatusEnum.SUCCESS
                      : UpdateOperationRequest.StatusEnum.FAILED)
              .tableUuid(entry.getTableUuid().orElse(null))
              .databaseName(entry.getDatabaseName())
              .tableName(entry.getTableName())
              .operationType(UpdateOperationRequest.OperationTypeEnum.SNAPSHOT_EXPIRATION)
              .failureReason(result.failureReason().orElse(null));
      if (!client.get().updateOperation(entry.getOperationId().orElse(null), body).isPresent()) {
        log.error(
            "Failed to report snapshot expiration result: operationId={} fqtn={}",
            entry.getOperationId().orElse(null),
            entry.getFqtn());
      }
    } catch (Throwable t) {
      log.error("Failed to report snapshot expiration result: fqtn={}", entry.getFqtn(), t);
    }
  }

  public static void main(String[] args) {
    OtelEmitter otelEmitter =
        new AppsOtelEmitter(Collections.singletonList(DefaultOtelConfig.getOpenTelemetry()));
    createApp(args, otelEmitter).run();
  }

  public static BatchedSnapshotExpirationSparkApp createApp(
      String[] args, OtelEmitter otelEmitter) {
    List<Option> extraOptions =
        Arrays.asList(
            new Option(null, "tableNames", true, "Comma-separated fully-qualified table names"),
            new Option(null, "operationIds", true, "Comma-separated operation ids, parallel"),
            new Option(null, "tableUuids", true, "Comma-separated table UUIDs, parallel"),
            new Option(null, "resultsEndpoint", true, "Base URL of the Optimizer Service"),
            new Option(null, "driverParallelism", true, "Worker threads in this batch"),
            new Option(null, "deleteFiles", false, "Delete files of expired snapshots"),
            new Option(null, "backupDir", true, "Backup directory for deleted data"));
    CommandLine cmdLine = createCommandLine(args, extraOptions);
    String resultsEndpoint = cmdLine.getOptionValue("resultsEndpoint");
    if (resultsEndpoint == null || resultsEndpoint.isEmpty()) {
      throw new IllegalArgumentException("--resultsEndpoint is required");
    }
    return new BatchedSnapshotExpirationSparkApp(
        getJobId(cmdLine),
        createStateManager(cmdLine, otelEmitter),
        otelEmitter,
        BatchedOrphanFilesDeletionSparkApp.buildEntries(
            cmdLine.getOptionValue("tableNames"),
            cmdLine.getOptionValue("operationIds"),
            cmdLine.getOptionValue("tableUuids")),
        resultsEndpoint,
        Integer.parseInt(cmdLine.getOptionValue("driverParallelism", "1")),
        cmdLine.hasOption("deleteFiles"),
        cmdLine.getOptionValue("backupDir", ".backup"));
  }

  /** Visible for tests. */
  List<BatchEntry> getEntries() {
    return Collections.unmodifiableList(entries);
  }

  /** Visible for tests. */
  boolean isDeleteFiles() {
    return deleteFiles;
  }
}
