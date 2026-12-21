package com.linkedin.openhouse.jobs.spark;

import com.linkedin.openhouse.common.metrics.DefaultOtelConfig;
import com.linkedin.openhouse.common.metrics.OtelEmitter;
import com.linkedin.openhouse.jobs.spark.optimizer.OptimizerServiceClient;
import com.linkedin.openhouse.jobs.spark.state.StateManager;
import com.linkedin.openhouse.jobs.util.AppsOtelEmitter;
import com.linkedin.openhouse.optimizer.client.model.SnapshotMetricsDto;
import com.linkedin.openhouse.optimizer.client.model.TableStatsPayload;
import com.linkedin.openhouse.optimizer.client.model.UpsertTableStatsRequest;
import com.linkedin.openhouse.optimizer.expiration.SnapshotExpirationAssessment;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.function.Function;
import java.util.stream.Collectors;
import lombok.Value;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.cli.CommandLine;
import org.apache.commons.cli.Option;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotSummary;
import org.apache.iceberg.Table;
import org.apache.spark.sql.Row;

/**
 * Daily snapshot expiration reconciliation and audit for whole databases.
 *
 * <p>Lists every table in the given databases from the catalog, not from the optimizer's records,
 * reassesses each from its current snapshot list, and reports its stats and assessment to the
 * optimizer as a commit would. This covers tables that never commit, lost commit notifications and
 * changes to the default policy; any table found due is then scheduled like any other.
 *
 * <p>The same pass is the audit. Each table falls in one category, logged by name and counted:
 *
 * <ul>
 *   <li>{@code past_deadline}: removable for longer than the deadline.
 *   <li>{@code at_risk}: removable for longer than the warning but not yet the deadline.
 *   <li>{@code due}: removable for less than the warning.
 *   <li>{@code unexpirable_deletes}: holds data a delete removed, and no expiration rule will
 *       remove it without a new commit (a branch, tag or minimum snapshot count keeps it).
 *   <li>{@code unreadable}: could not be read or reported.
 *   <li>{@code clear}: nothing removable now.
 * </ul>
 *
 * <p>{@code --databases '*'} reconciles every database in the catalog.
 */
@Slf4j
public class SnapshotExpirationReconciliationSparkApp extends BaseSparkApp {

  private static final String ALL_DATABASES = "*";

  /** One table's audit outcome. */
  enum Category {
    PAST_DEADLINE,
    AT_RISK,
    DUE,
    UNEXPIRABLE_DELETES,
    UNREADABLE,
    CLEAR
  }

  /** How many tables fell in each category. */
  @Value
  static class Summary {
    Map<Category, Long> tablesByCategory;

    long count(Category category) {
      return tablesByCategory.getOrDefault(category, 0L);
    }
  }

  private final List<String> databases;
  private final String resultsEndpoint;
  private final int driverParallelism;
  private final Duration deadline;
  private final Duration warning;

  public SnapshotExpirationReconciliationSparkApp(
      String jobId,
      StateManager stateManager,
      OtelEmitter otelEmitter,
      List<String> databases,
      String resultsEndpoint,
      int driverParallelism,
      Duration deadline,
      Duration warning) {
    super(jobId, stateManager, otelEmitter);
    this.databases = databases;
    this.resultsEndpoint = resultsEndpoint;
    this.driverParallelism = Math.max(1, driverParallelism);
    this.deadline = deadline;
    this.warning = warning;
  }

  @Override
  protected void runInner(Operations ops) {
    Summary summary = reconcile(ops);
    long total = summary.getTablesByCategory().values().stream().mapToLong(Long::longValue).sum();
    if (total > 0 && summary.count(Category.UNREADABLE) == total) {
      throw new RuntimeException(String.format("All %d tables were unreadable", total));
    }
  }

  /** Reassesses, reports and audits every table; returns the counts per category. */
  Summary reconcile(Operations ops) {
    Optional<OptimizerServiceClient> client =
        Optional.ofNullable(resultsEndpoint).map(OptimizerServiceClient::new);
    List<String> tables =
        resolveDatabases(ops).stream()
            .flatMap(database -> listTables(ops, database).stream())
            .collect(Collectors.toList());
    log.info("Snapshot expiration reconciliation: {} table(s) in {}", tables.size(), databases);
    ExecutorService pool = Executors.newFixedThreadPool(driverParallelism);
    List<Category> categories;
    try {
      List<Future<Category>> outcomes =
          tables.stream()
              .map(fqtn -> pool.submit(() -> reconcileTable(ops, fqtn, client)))
              .collect(Collectors.toList());
      categories =
          outcomes.stream()
              .map(SnapshotExpirationReconciliationSparkApp::await)
              .collect(Collectors.toList());
    } finally {
      pool.shutdown();
    }
    Summary summary =
        new Summary(
            categories.stream()
                .collect(Collectors.groupingBy(Function.identity(), Collectors.counting())));
    summary
        .getTablesByCategory()
        .forEach(
            (category, count) ->
                otelEmitter.count(
                    METRICS_SCOPE,
                    "snapshot_expiration_" + category.name().toLowerCase(),
                    count,
                    Attributes.of(
                        AttributeKey.stringKey("databases"), String.join(",", databases))));
    log.info("Snapshot expiration reconciliation finished: {}", summary.getTablesByCategory());
    return summary;
  }

  private static Category await(Future<Category> outcome) {
    try {
      return outcome.get();
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      return Category.UNREADABLE;
    } catch (ExecutionException e) {
      log.error("Reconciliation worker failed outside its own handling", e.getCause());
      return Category.UNREADABLE;
    }
  }

  private List<String> resolveDatabases(Operations ops) {
    if (!databases.contains(ALL_DATABASES)) {
      return databases;
    }
    return ops.spark().sql("SHOW DATABASES").collectAsList().stream()
        .map(row -> row.getString(0))
        .collect(Collectors.toList());
  }

  private static List<String> listTables(Operations ops, String database) {
    return ops.spark().sql(String.format("SHOW TABLES IN %s", database)).collectAsList().stream()
        .map((Row row) -> database + "." + row.getString(1))
        .collect(Collectors.toList());
  }

  /** Reassesses one table, reports it, and returns its category; never throws. */
  private Category reconcileTable(
      Operations ops, String fqtn, Optional<OptimizerServiceClient> client) {
    try {
      Table table = ops.getTable(fqtn);
      SnapshotExpirationAssessment assessment = BatchedSnapshotExpirationSparkApp.assess(table);
      report(fqtn, table, assessment, client);
      Category category = categorize(assessment);
      if (category != Category.CLEAR && category != Category.DUE) {
        log.warn(
            "Snapshot expiration audit: {} is {} (removable since {}, next due {})",
            fqtn,
            category,
            assessment.getExpirableSince().orElse(null),
            assessment.getNextDueAt().orElse(null));
      }
      return category;
    } catch (Throwable t) {
      log.warn("Snapshot expiration audit: {} is UNREADABLE", fqtn, t);
      return Category.UNREADABLE;
    }
  }

  Category categorize(SnapshotExpirationAssessment assessment) {
    Optional<Duration> removableFor =
        assessment
            .getExpirableSince()
            .map(since -> Duration.between(since, assessment.getAssessedAt()));
    if (removableFor.filter(age -> age.compareTo(deadline) > 0).isPresent()) {
      return Category.PAST_DEADLINE;
    }
    if (removableFor.filter(age -> age.compareTo(warning) > 0).isPresent()) {
      return Category.AT_RISK;
    }
    if (removableFor.isPresent()) {
      return Category.DUE;
    }
    if (assessment.isRetainedDeletes() && !assessment.getNextDueAt().isPresent()) {
      return Category.UNEXPIRABLE_DELETES;
    }
    return Category.CLEAR;
  }

  /** Writes the table's stats and assessment to the optimizer; a failure makes it unreadable. */
  private void report(
      String fqtn,
      Table table,
      SnapshotExpirationAssessment assessment,
      Optional<OptimizerServiceClient> client) {
    if (!client.isPresent()) {
      return;
    }
    String tableUuid =
        table.properties().get(BatchedSnapshotExpirationSparkApp.TABLE_UUID_PROPERTY);
    if (tableUuid == null) {
      throw new IllegalStateException(fqtn + " has no table UUID");
    }
    String[] databaseAndTable = fqtn.split("\\.", 2);
    UpsertTableStatsRequest request =
        new UpsertTableStatsRequest()
            .databaseName(databaseAndTable[0])
            .tableName(databaseAndTable[1])
            .stats(new TableStatsPayload().snapshot(currentSnapshotMetrics(table)))
            .tableProperties(table.properties())
            .snapshotExpiration(BatchedSnapshotExpirationSparkApp.toApi(assessment));
    if (!client.get().upsertTableStats(tableUuid, request).isPresent()) {
      throw new IllegalStateException("Failed to report " + fqtn + " to the optimizer");
    }
  }

  private static SnapshotMetricsDto currentSnapshotMetrics(Table table) {
    SnapshotMetricsDto metrics = new SnapshotMetricsDto().tableLocation(table.location());
    Snapshot current = table.currentSnapshot();
    if (current == null || current.summary() == null) {
      return metrics;
    }
    return metrics
        .tableSizeBytes(parse(current.summary().get(SnapshotSummary.TOTAL_FILE_SIZE_PROP)))
        .numCurrentFiles(parse(current.summary().get(SnapshotSummary.TOTAL_DATA_FILES_PROP)));
  }

  private static Long parse(String value) {
    try {
      return value == null ? null : Long.parseLong(value.trim());
    } catch (NumberFormatException malformed) {
      return null;
    }
  }

  public static void main(String[] args) {
    OtelEmitter otelEmitter =
        new AppsOtelEmitter(Collections.singletonList(DefaultOtelConfig.getOpenTelemetry()));
    createApp(args, otelEmitter).run();
  }

  public static SnapshotExpirationReconciliationSparkApp createApp(
      String[] args, OtelEmitter otelEmitter) {
    List<Option> extraOptions =
        Arrays.asList(
            new Option(null, "databases", true, "Comma-separated databases, or * for all"),
            new Option(null, "resultsEndpoint", true, "Base URL of the Optimizer Service"),
            new Option(null, "driverParallelism", true, "Worker threads"),
            new Option(null, "deadlineHours", true, "Snapshot expiration deadline in hours"),
            new Option(null, "warningHours", true, "At-risk threshold in hours"));
    CommandLine cmdLine = createCommandLine(args, extraOptions);
    String databases = cmdLine.getOptionValue("databases");
    if (databases == null || databases.trim().isEmpty()) {
      throw new IllegalArgumentException("--databases is required");
    }
    return new SnapshotExpirationReconciliationSparkApp(
        getJobId(cmdLine),
        createStateManager(cmdLine, otelEmitter),
        otelEmitter,
        Arrays.stream(databases.split(","))
            .map(String::trim)
            .filter(database -> !database.isEmpty())
            .collect(Collectors.toList()),
        cmdLine.getOptionValue("resultsEndpoint"),
        Integer.parseInt(cmdLine.getOptionValue("driverParallelism", "8")),
        Duration.ofHours(Long.parseLong(cmdLine.getOptionValue("deadlineHours", "72"))),
        Duration.ofHours(Long.parseLong(cmdLine.getOptionValue("warningHours", "48"))));
  }
}
