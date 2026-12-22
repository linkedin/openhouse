package com.linkedin.openhouse.jobs.spark;

import com.linkedin.openhouse.common.metrics.DefaultOtelConfig;
import com.linkedin.openhouse.common.metrics.OtelEmitter;
import com.linkedin.openhouse.jobs.exception.OperationTaskException;
import com.linkedin.openhouse.jobs.exception.TableValidationException;
import com.linkedin.openhouse.jobs.spark.optimizer.OptimizerServiceClient;
import com.linkedin.openhouse.jobs.spark.state.StateManager;
import com.linkedin.openhouse.jobs.util.AppConstants;
import com.linkedin.openhouse.jobs.util.AppsOtelEmitter;
import com.linkedin.openhouse.jobs.util.TableStateValidator;
import com.linkedin.openhouse.optimizer.client.model.RecordSnapshotExpirationRequest;
import com.linkedin.openhouse.optimizer.client.model.SnapshotExpiration;
import com.linkedin.openhouse.optimizer.client.model.UpdateOperationRequest;
import com.linkedin.openhouse.optimizer.expiration.SnapshotExpirationAssessment;
import com.linkedin.openhouse.optimizer.expiration.SnapshotExpirationPolicy;
import com.linkedin.openhouse.optimizer.expiration.TableSnapshots;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import lombok.Builder;
import lombok.NonNull;
import lombok.Value;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.cli.CommandLine;
import org.apache.commons.cli.Option;
import org.apache.commons.cli.ParseException;
import org.apache.commons.lang3.StringUtils;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableProperties;

/**
 * Batched snapshot expiration Spark app. One Spark job expires snapshots for the tables the
 * optimizer scheduler packed into a batch, each on a worker thread, and reports each table's
 * outcome independently.
 *
 * <p>For each table the job first reassesses the current snapshot list. When no removable snapshot,
 * branch or tag still reaches deleted data, the job reports success and skips the table, which
 * covers an outdated queue entry. Otherwise the job expires with the table's own history policy,
 * exactly as the single-table {@link SnapshotsExpirationSparkApp} does, and first sets OpenHouse's
 * 7-day branch and tag age on a table that lacks it, so stale branches and tags go in the same run.
 * It then validates the table as the single-table job does. After each table, expired or skipped,
 * the job reports the table's fresh assessment so the optimizer records what remains.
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

  /**
   * Most tables one job accepts. The tables travel as parallel comma-separated arguments, so this
   * keeps the command line well under the typical Linux {@code ARG_MAX}. The scheduler sizes jobs
   * with {@code optimizer.scheduler.snapshot-expiration.max-tables-per-bin}, default 50.
   */
  private static final int MAX_BATCH_SIZE = 200;

  private final List<BatchEntry> entries;
  private final Optional<String> resultsEndpoint;
  private final int driverParallelism;
  private final boolean deleteFiles;
  private final String backupDir;

  public BatchedSnapshotExpirationSparkApp(
      String jobId,
      StateManager stateManager,
      OtelEmitter otelEmitter,
      List<BatchEntry> entries,
      Optional<String> resultsEndpoint,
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
  protected boolean isSystemAction() {
    return true;
  }

  @Override
  protected void runInner(Operations ops) throws OperationTaskException {
    log.info(
        "Batched snapshot expiration start: entries={} driverParallelism={} deleteFiles={}",
        entries.size(),
        driverParallelism,
        deleteFiles);
    Optional<OptimizerServiceClient> client = resultsEndpoint.map(OptimizerServiceClient::new);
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
      throw new OperationTaskException(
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
        validate(ops, fqtn);
      }
      log.info("Snapshot expiration success: fqtn={} expired={}", fqtn, due);
      reportAssessment(
          entry,
          Optional.ofNullable(
              entry.getTableUuid().orElseGet(() -> table.properties().get(TABLE_UUID_PROPERTY))),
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
   * Runs the post-expiration checks the single-table job runs, so a table whose metadata or data
   * queries fail after expiration is reported as failed.
   */
  private void validate(Operations ops, String fqtn) {
    try {
      TableStateValidator.run(ops.spark(), fqtn);
    } catch (TableValidationException e) {
      otelEmitter.count(
          METRICS_SCOPE,
          "post_run_validation_error",
          1,
          Attributes.of(
              AttributeKey.stringKey(AppConstants.TABLE_NAME),
              fqtn,
              AttributeKey.stringKey(AppConstants.JOB_NAME),
              BatchedSnapshotExpirationSparkApp.class.getSimpleName()));
      throw e;
    }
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
                            .id(snapshot.snapshotId())
                            .parentId(Optional.ofNullable(snapshot.parentId()))
                            .createdAt(Instant.ofEpochMilli(snapshot.timestampMillis()))
                            .operation(Optional.ofNullable(snapshot.operation()))
                            .summary(
                                Optional.ofNullable(snapshot.summary())
                                    .orElse(Collections.emptyMap()))
                            .build())
                .collect(Collectors.toList()))
        .references(
            metadata.refs().entrySet().stream()
                .map(
                    reference ->
                        TableSnapshots.Reference.builder()
                            .name(reference.getKey())
                            .snapshotId(reference.getValue().snapshotId())
                            .branch(reference.getValue().isBranch())
                            .maxRefAgeMillis(
                                Optional.ofNullable(reference.getValue().maxRefAgeMs()))
                            .maxSnapshotAgeMillis(
                                Optional.ofNullable(reference.getValue().maxSnapshotAgeMs()))
                            .minSnapshotsToKeep(
                                Optional.ofNullable(reference.getValue().minSnapshotsToKeep()))
                            .build())
                .collect(Collectors.toList()))
        .properties(metadata.properties())
        .build();
  }

  /** Records the fresh assessment; a failed report is logged, and the next commit reports again. */
  private void reportAssessment(
      BatchEntry entry,
      Optional<String> tableUuid,
      SnapshotExpirationAssessment assessment,
      Optional<OptimizerServiceClient> client) {
    if (!client.isPresent()) {
      return;
    }
    if (!tableUuid.isPresent()) {
      log.warn(
          "Skipping snapshot expiration assessment report without a table UUID: fqtn={}",
          entry.getFqtn());
      return;
    }
    try {
      SnapshotExpiration body = toApi(assessment);
      client
          .get()
          .recordSnapshotExpiration(
              tableUuid.get(),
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
    if (!entry.getOperationId().isPresent()) {
      log.warn(
          "Skipping snapshot expiration result report without an operation id: fqtn={}",
          entry.getFqtn());
      return;
    }
    String operationId = entry.getOperationId().get();
    try {
      UpdateOperationRequest body =
          new UpdateOperationRequest()
              .operationId(operationId)
              .status(
                  result.isSuccess()
                      ? UpdateOperationRequest.StatusEnum.SUCCESS
                      : UpdateOperationRequest.StatusEnum.FAILED)
              .tableUuid(entry.getTableUuid().orElse(null))
              .databaseName(entry.getDatabaseName())
              .tableName(entry.getTableName())
              .operationType(UpdateOperationRequest.OperationTypeEnum.SNAPSHOT_EXPIRATION)
              .failureReason(result.failureReason().orElse(null));
      if (!client.get().updateOperation(operationId, body).isPresent()) {
        log.error(
            "Failed to report snapshot expiration result: operationId={} fqtn={}",
            operationId,
            entry.getFqtn());
      }
    } catch (Throwable t) {
      log.error("Failed to report snapshot expiration result: fqtn={}", entry.getFqtn(), t);
    }
  }

  /** One table in the batch, with the operation and table UUID the optimizer gave it. */
  @Value
  @Builder
  static class BatchEntry {
    @NonNull String fqtn;
    @NonNull Optional<String> operationId;
    @NonNull Optional<String> tableUuid;
    @NonNull String databaseName;
    @NonNull String tableName;
  }

  public static void main(String[] args) throws ParseException {
    OtelEmitter otelEmitter =
        new AppsOtelEmitter(Collections.singletonList(DefaultOtelConfig.getOpenTelemetry()));
    createApp(args, otelEmitter).run();
  }

  public static BatchedSnapshotExpirationSparkApp createApp(String[] args, OtelEmitter otelEmitter)
      throws ParseException {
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
      throw new ParseException("--resultsEndpoint is required");
    }
    return new BatchedSnapshotExpirationSparkApp(
        getJobId(cmdLine),
        createStateManager(cmdLine, otelEmitter),
        otelEmitter,
        buildEntries(
            cmdLine.getOptionValue("tableNames"),
            cmdLine.getOptionValue("operationIds"),
            cmdLine.getOptionValue("tableUuids")),
        Optional.of(resultsEndpoint),
        Integer.parseInt(cmdLine.getOptionValue("driverParallelism", "1")),
        cmdLine.hasOption("deleteFiles"),
        cmdLine.getOptionValue("backupDir", ".backup"));
  }

  /**
   * Builds the batch from the parallel comma-separated arguments. Operation ids and table UUIDs are
   * optional, and when given hold one value per table.
   */
  static List<BatchEntry> buildEntries(String tableNames, String operationIds, String tableUuids)
      throws ParseException {
    if (StringUtils.isBlank(tableNames)) {
      throw new ParseException("--tableNames is required and must be non-empty");
    }
    List<String> tables =
        Arrays.stream(tableNames.split(",")).map(String::trim).collect(Collectors.toList());
    if (tables.size() > MAX_BATCH_SIZE) {
      throw new ParseException(
          String.format(
              "Batch size %d exceeds the snapshot expiration limit of %d; reduce"
                  + " optimizer.scheduler.snapshot-expiration.max-tables-per-bin",
              tables.size(), MAX_BATCH_SIZE));
    }
    Optional<List<String>> operations = parallelValues("operationIds", operationIds, tables.size());
    Optional<List<String>> uuids = parallelValues("tableUuids", tableUuids, tables.size());
    List<String> malformed =
        tables.stream().filter(fqtn -> !fqtn.matches("[^.]+\\..+")).collect(Collectors.toList());
    if (!malformed.isEmpty()) {
      throw new ParseException(
          "tableNames entries must be fully-qualified (db.table): " + malformed);
    }
    return IntStream.range(0, tables.size())
        .mapToObj(
            index ->
                BatchEntry.builder()
                    .fqtn(tables.get(index))
                    .operationId(operations.map(values -> values.get(index)))
                    .tableUuid(uuids.map(values -> values.get(index)))
                    .databaseName(tables.get(index).split("\\.", 2)[0])
                    .tableName(tables.get(index).split("\\.", 2)[1])
                    .build())
        .collect(Collectors.toList());
  }

  private static Optional<List<String>> parallelValues(String option, String csv, int tableCount)
      throws ParseException {
    if (StringUtils.isBlank(csv)) {
      return Optional.empty();
    }
    List<String> values =
        Arrays.stream(csv.split(",")).map(String::trim).collect(Collectors.toList());
    if (values.size() != tableCount) {
      throw new ParseException(
          String.format("--%s has %d values for %d tables", option, values.size(), tableCount));
    }
    return Optional.of(values);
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
