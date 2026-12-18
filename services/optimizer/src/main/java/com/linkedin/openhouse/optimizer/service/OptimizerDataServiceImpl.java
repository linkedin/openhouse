package com.linkedin.openhouse.optimizer.service;

import com.linkedin.openhouse.optimizer.analyzer.AnalyzeRequest;
import com.linkedin.openhouse.optimizer.analyzer.AnalyzerRunner;
import com.linkedin.openhouse.optimizer.db.TableOperationsHistoryRow;
import com.linkedin.openhouse.optimizer.db.TableOperationsRow;
import com.linkedin.openhouse.optimizer.db.TableStatsHistoryRow;
import com.linkedin.openhouse.optimizer.db.TableStatsRow;
import com.linkedin.openhouse.optimizer.metrics.OperationEventPublisher;
import com.linkedin.openhouse.optimizer.metrics.TableMetrics;
import com.linkedin.openhouse.optimizer.metrics.TableMetricsPublisher;
import com.linkedin.openhouse.optimizer.model.HistoryStatusDto;
import com.linkedin.openhouse.optimizer.model.MetricDto;
import com.linkedin.openhouse.optimizer.model.OperationEventDto;
import com.linkedin.openhouse.optimizer.model.OperationStatusDto;
import com.linkedin.openhouse.optimizer.model.OperationTypeDto;
import com.linkedin.openhouse.optimizer.model.TableDto;
import com.linkedin.openhouse.optimizer.model.TableMetricDto;
import com.linkedin.openhouse.optimizer.model.TableOperationDto;
import com.linkedin.openhouse.optimizer.model.TableOperationsHistoryDto;
import com.linkedin.openhouse.optimizer.model.TableStatsDto;
import com.linkedin.openhouse.optimizer.model.TableStatsHistoryDto;
import com.linkedin.openhouse.optimizer.repository.TableMetricsRepository;
import com.linkedin.openhouse.optimizer.repository.TableOperationsHistoryRepository;
import com.linkedin.openhouse.optimizer.repository.TableOperationsRepository;
import com.linkedin.openhouse.optimizer.repository.TableStatsHistoryRepository;
import com.linkedin.openhouse.optimizer.repository.TableStatsRepository;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.stream.Collectors;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.domain.PageRequest;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionTemplate;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

/**
 * Implementation of {@link OptimizerDataService}.
 *
 * <p>Operates purely on model/ and db/ types. Conversion happens via the {@code toRow()} / {@code
 * fromRow(...)} methods on the model types themselves — no injected mapper. No api/-package types
 * appear in this class.
 */
@Service
@Slf4j
public class OptimizerDataServiceImpl implements OptimizerDataService {

  private final TableOperationsRepository operationsRepository;
  private final TableOperationsHistoryRepository historyRepository;
  private final TableStatsRepository statsRepository;
  private final TableStatsHistoryRepository statsHistoryRepository;
  private final TableMetricsRepository healthRepository;
  private final AnalyzerRunner analyzerRunner;
  private final TransactionTemplate transactionTemplate;
  private final TableMetricsPublisher tableMetricsPublisher;
  private final OperationEventPublisher operationEventPublisher;
  private final String clusterName;

  @Autowired
  public OptimizerDataServiceImpl(
      TableOperationsRepository operationsRepository,
      TableOperationsHistoryRepository historyRepository,
      TableStatsRepository statsRepository,
      TableStatsHistoryRepository statsHistoryRepository,
      TableMetricsRepository healthRepository,
      AnalyzerRunner analyzerRunner,
      TransactionTemplate transactionTemplate,
      TableMetricsPublisher tableMetricsPublisher,
      OperationEventPublisher operationEventPublisher,
      @Value("${cluster.name:unknown}") String clusterName) {
    this.operationsRepository = operationsRepository;
    this.historyRepository = historyRepository;
    this.statsRepository = statsRepository;
    this.statsHistoryRepository = statsHistoryRepository;
    this.healthRepository = healthRepository;
    this.analyzerRunner = analyzerRunner;
    this.transactionTemplate = transactionTemplate;
    this.tableMetricsPublisher = tableMetricsPublisher;
    this.operationEventPublisher = operationEventPublisher;
    this.clusterName = clusterName;
  }

  static final int MAX_FAILURE_STACK_TRACE_LENGTH = 4096;

  // --- TableOperations ---

  @Override
  public List<TableOperationDto> listTableOperations(
      Optional<OperationTypeDto> operationType,
      Optional<OperationStatusDto> status,
      Optional<String> databaseName,
      Optional<String> tableName,
      Optional<String> tableUuid,
      int limit) {
    return operationsRepository
        .find(
            operationType.map(OperationTypeDto::toDb),
            status.map(OperationStatusDto::toDb),
            tableUuid,
            databaseName,
            tableName,
            Optional.empty(),
            Optional.empty(),
            PageRequest.of(0, limit))
        .stream()
        .map(TableOperationDto::fromRow)
        .collect(Collectors.toList());
  }

  @Override
  public Optional<TableOperationsHistoryDto> updateOperation(
      String operationId,
      HistoryStatusDto status,
      String failureReason,
      String failureStackTrace,
      List<MetricDto> metrics) {
    // Persist history, retry timing, and current-state table_metrics atomically in one
    // database transaction so DB state never diverges from job completion. External sinks (e.g.
    // Kafka) run post-commit so broker latency or outages never hold a DB connection or fail the
    // worker callback.
    Optional<CompletedOperation> completed =
        transactionTemplate.execute(
            tx ->
                operationsRepository
                    .findById(operationId)
                    .map(
                        row -> {
                          boolean succeeded = status == HistoryStatusDto.SUCCESS;
                          Instant completedAt = Instant.now();
                          OperationTypeDto operationType =
                              OperationTypeDto.fromDb(row.getOperationType());
                          TableOperationsHistoryDto saved =
                              TableOperationsHistoryDto.fromRow(
                                  historyRepository.save(
                                      TableOperationsHistoryDto.builder()
                                          .id(row.getId())
                                          .tableUuid(row.getTableUuid())
                                          .databaseName(row.getDatabaseName())
                                          .tableName(row.getTableName())
                                          .operationType(operationType)
                                          .completedAt(completedAt)
                                          .status(status)
                                          .failureReason(
                                              succeeded ? null : boundFailureReason(failureReason))
                                          .build()
                                          .toRow()));
                          // Write the next retry time on the operation row from this outcome, so a
                          // reported failure retries after its backoff instead of waiting out the
                          // stale-timeout.
                          analyzerRunner
                              .nextEligibleAt(
                                  operationType, completedAt, succeeded, row.getAttempts())
                              .ifPresent(
                                  nextEligibleAt ->
                                      operationsRepository.save(
                                          row.toBuilder().nextEligibleAt(nextEligibleAt).build()));
                          List<TableMetricDto> stateTableMetrics = new ArrayList<>();
                          Map<String, Double> runMetrics = new LinkedHashMap<>();
                          if (metrics != null && !metrics.isEmpty()) {
                            for (MetricDto obs : metrics) {
                              if (TableMetrics.isRunMetric(obs.getMetric())) {
                                if (obs.getValue() != null) {
                                  runMetrics.put(
                                      TableMetrics.stripRunPrefix(obs.getMetric()), obs.getValue());
                                }
                              } else {
                                stateTableMetrics.add(
                                    enrichMetric(row, operationType, completedAt, obs));
                              }
                            }
                            if (!stateTableMetrics.isEmpty()) {
                              healthRepository.upsertAll(
                                  stateTableMetrics.stream()
                                      .map(TableMetricDto::toRow)
                                      .collect(Collectors.toList()));
                            }
                          }
                          return new CompletedOperation(
                              row,
                              operationType,
                              completedAt,
                              saved,
                              stateTableMetrics,
                              runMetrics);
                        }));
    if (completed == null || completed.isEmpty()) {
      return Optional.empty();
    }
    CompletedOperation result = completed.get();
    if (!result.stateTableMetrics.isEmpty()) {
      tableMetricsPublisher.publish(result.stateTableMetrics);
    }
    Map<String, Double> runMetrics = result.runMetrics;
    boolean succeeded = status == HistoryStatusDto.SUCCESS;
    operationEventPublisher.publish(
        OperationEventDto.builder()
            .cluster(clusterName)
            .operationId(result.row.getId())
            .tableUuid(result.row.getTableUuid())
            .databaseName(result.row.getDatabaseName())
            .tableName(result.row.getTableName())
            .operationType(result.operationType.name())
            .eventType(
                succeeded
                    ? OperationEventDto.EventType.SUCCEEDED
                    : OperationEventDto.EventType.FAILED)
            .eventTime(result.completedAt)
            .jobId(result.row.getJobId())
            .attempts(result.row.getAttempts())
            .failureReason(result.saved.getFailureReason())
            .failureStackTrace(succeeded ? null : boundStackTrace(failureStackTrace))
            .runMetrics(runMetrics.isEmpty() ? null : Collections.unmodifiableMap(runMetrics))
            .build());
    return Optional.of(result.saved);
  }

  TableMetricDto enrichMetric(
      TableOperationsRow row, OperationTypeDto operationType, Instant completedAt, MetricDto obs) {
    return TableMetricDto.builder()
        .cluster(clusterName)
        .tableUuid(row.getTableUuid())
        .databaseName(row.getDatabaseName())
        .tableName(row.getTableName())
        .source(operationType.name())
        .observedAt(obs.getObservedAt() != null ? obs.getObservedAt() : completedAt)
        .metric(obs.getMetric())
        .value(obs.getValue())
        .unit(obs.getUnit())
        .jobId(row.getJobId())
        .build();
  }

  private static final class CompletedOperation {
    final TableOperationsRow row;
    final OperationTypeDto operationType;
    final Instant completedAt;
    final TableOperationsHistoryDto saved;
    final List<TableMetricDto> stateTableMetrics;
    final Map<String, Double> runMetrics;

    CompletedOperation(
        TableOperationsRow row,
        OperationTypeDto operationType,
        Instant completedAt,
        TableOperationsHistoryDto saved,
        List<TableMetricDto> stateTableMetrics,
        Map<String, Double> runMetrics) {
      this.row = row;
      this.operationType = operationType;
      this.completedAt = completedAt;
      this.saved = saved;
      this.stateTableMetrics = stateTableMetrics;
      this.runMetrics = runMetrics;
    }
  }

  /**
   * Enforce the {@code failure_reason} column bound server-side. The Spark caller already
   * truncates, but a longer value would otherwise be rejected by MySQL strict mode and fail the
   * history insert, losing the operation's terminal status along with its message.
   */
  private static String boundFailureReason(String failureReason) {
    if (failureReason == null
        || failureReason.length() <= TableOperationsHistoryRow.FAILURE_REASON_MAX_LENGTH) {
      return failureReason;
    }
    return failureReason.substring(0, TableOperationsHistoryRow.FAILURE_REASON_MAX_LENGTH);
  }

  @Override
  public Optional<TableOperationDto> getTableOperation(String id) {
    return operationsRepository.findById(id).map(TableOperationDto::fromRow);
  }

  // --- TableStatsDto ---

  @Override
  @Transactional
  public TableStatsDto upsertTableStats(TableStatsDto stats) {
    Instant now = Instant.now();
    String tableUuid = stats.getTableUuid();

    TableStatsRow row =
        statsRepository
            .findById(tableUuid)
            .map(
                existing ->
                    existing
                        .toBuilder()
                        .databaseName(stats.getDatabaseName())
                        .tableName(stats.getTableName())
                        .snapshot(stats.toSnapshotRow())
                        .tableProperties(stats.getTableProperties())
                        .updatedAt(now)
                        .build())
            .orElse(stats.toBuilder().updatedAt(now).build().toRow());
    // 1. Update the current per-table stats in MySQL (one row per table, upserted in place).
    TableStatsRow saved = statsRepository.save(row);

    // 2. Append this commit's stats to the historical stats table. History starts with a short
    //    retention (4 days). In the future we may add an aggregate table holding stats rolled up
    //    over multiple days; that aggregation path could be a streaming job or a MySQL query. It is
    //    not needed now and will be decided when required.
    statsHistoryRepository.save(
        TableStatsHistoryRow.builder()
            .id(UUID.randomUUID().toString())
            .tableUuid(tableUuid)
            .databaseName(stats.getDatabaseName())
            .tableName(stats.getTableName())
            .snapshot(stats.toSnapshotRow())
            .delta(stats.toDeltaRow())
            .recordedAt(now)
            .build());

    // 3. Non-blocking trigger of commit-driven analysis as upsertTableStats does not need response
    //    from analyze, reusing the in-memory stats (no re-read).
    triggerCommitDrivenAnalysis(TableDto.fromRow(saved));

    return TableStatsDto.fromRow(saved);
  }

  /**
   * Best-effort, non-blocking commit-driven analysis for the just-committed table, using the stats
   * already in memory ({@link TableDto} built from the saved row) so the analyzer does not re-read
   * {@code table_stats}. The work is handed to a bounded-elastic worker and the caller returns
   * immediately, so the stats upsert never waits on analysis. Failures are logged and swallowed:
   * analysis is an optimization and the periodic full scan reconciles anything a transient failure
   * skips — so a trigger failure must never fail the stats upsert.
   */
  private void triggerCommitDrivenAnalysis(TableDto table) {
    Mono.fromRunnable(() -> analyzerRunner.analyze(AnalyzeRequest.builder().table(table).build()))
        .subscribeOn(Schedulers.boundedElastic())
        .doOnError(
            e ->
                log.warn(
                    "Commit-driven analysis trigger failed for {}.{} (uuid={}); skipping",
                    table.getDatabaseName(),
                    table.getTableId(),
                    table.getTableUuid(),
                    e))
        .onErrorComplete()
        .subscribe();
  }

  @Override
  public Optional<TableStatsDto> getTableStats(String tableUuid) {
    return statsRepository.findById(tableUuid).map(TableStatsDto::fromRow);
  }

  @Override
  public void deleteTableData(String tableUuid) {
    // Purge only the table's current state: its stats row (so the analyzer stops seeing it) and its
    // queued/active operations (so nothing is scheduled for a vanished table). Both deletes are
    // idempotent and run in one transaction. History (stats and operations) is kept for historical
    // and offline (CDC) use and ages out by TTL. No analysis is triggered: the table is gone.
    transactionTemplate.executeWithoutResult(
        tx -> {
          int stats = statsRepository.deleteByTableUuid(tableUuid);
          int operations = operationsRepository.deleteByTableUuid(tableUuid);
          int metrics = healthRepository.deleteByTableUuid(tableUuid);
          log.info(
              "Deleted current optimizer state for tableUuid {}: stats={}, operations={}, observations={}",
              tableUuid,
              stats,
              operations,
              metrics);
        });
  }

  @Override
  public List<TableStatsDto> listTableStats(
      Optional<String> databaseName,
      Optional<String> tableName,
      Optional<String> tableUuid,
      int limit) {
    return statsRepository.find(databaseName, tableName, tableUuid, PageRequest.of(0, limit))
        .stream()
        .map(TableStatsDto::fromRow)
        .collect(Collectors.toList());
  }

  @Override
  public List<TableStatsHistoryDto> getStatsHistory(
      String tableUuid, Optional<Instant> since, int limit) {
    return statsHistoryRepository.find(tableUuid, since, PageRequest.of(0, limit)).stream()
        .map(TableStatsHistoryDto::fromRow)
        .collect(Collectors.toList());
  }

  // --- TableOperationsHistoryDto ---

  @Override
  @Transactional
  public TableOperationsHistoryDto appendHistory(TableOperationsHistoryDto history) {
    TableOperationsHistoryDto toWrite =
        history
            .toBuilder()
            .completedAt(
                history.getCompletedAt() != null ? history.getCompletedAt() : Instant.now())
            .build();
    return TableOperationsHistoryDto.fromRow(historyRepository.save(toWrite.toRow()));
  }

  @Override
  public List<TableOperationsHistoryDto> getHistory(String tableUuid, int limit) {
    return historyRepository.find(tableUuid, PageRequest.of(0, limit)).stream()
        .map(TableOperationsHistoryDto::fromRow)
        .collect(Collectors.toList());
  }

  private static String boundStackTrace(String stackTrace) {
    if (stackTrace == null || stackTrace.length() <= MAX_FAILURE_STACK_TRACE_LENGTH) {
      return stackTrace;
    }
    return stackTrace.substring(0, MAX_FAILURE_STACK_TRACE_LENGTH);
  }
}
