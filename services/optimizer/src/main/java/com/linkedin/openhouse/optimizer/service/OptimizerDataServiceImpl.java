package com.linkedin.openhouse.optimizer.service;

import com.linkedin.openhouse.optimizer.analyzer.AnalyzeRequest;
import com.linkedin.openhouse.optimizer.analyzer.AnalyzerRunner;
import com.linkedin.openhouse.optimizer.db.HistoryStatus;
import com.linkedin.openhouse.optimizer.db.TableMetricsRow;
import com.linkedin.openhouse.optimizer.db.TableOperationsHistoryRow;
import com.linkedin.openhouse.optimizer.db.TableOperationsRow;
import com.linkedin.openhouse.optimizer.db.TableStatsHistoryRow;
import com.linkedin.openhouse.optimizer.db.TableStatsRow;
import com.linkedin.openhouse.optimizer.metrics.TableMetricSpec;
import com.linkedin.openhouse.optimizer.metrics.TableMetrics;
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
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.stream.Collectors;
import javax.persistence.EntityExistsException;
import javax.persistence.EntityManager;
import lombok.NonNull;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.data.domain.PageRequest;
import org.springframework.stereotype.Service;
import org.springframework.transaction.TransactionStatus;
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
  private final EntityManager entityManager;
  private final TransactionTemplate transactions;
  private final TableStatsRepository statsRepository;
  private final TableStatsHistoryRepository statsHistoryRepository;
  private final TableMetricsRepository metricsRepository;
  private final AnalyzerRunner analyzerRunner;
  private final ApplicationEventPublisher eventPublisher;
  private final String clusterName;
  private final List<TableMetricSpec> metricSpecs;
  private final ObjectProvider<MeterRegistry> meterRegistryProvider;

  @Autowired
  public OptimizerDataServiceImpl(
      TableOperationsRepository operationsRepository,
      TableOperationsHistoryRepository historyRepository,
      EntityManager entityManager,
      TransactionTemplate transactions,
      TableStatsRepository statsRepository,
      TableStatsHistoryRepository statsHistoryRepository,
      TableMetricsRepository metricsRepository,
      AnalyzerRunner analyzerRunner,
      ApplicationEventPublisher eventPublisher,
      @Value("${cluster.name:unknown}") String clusterName,
      List<TableMetricSpec> metricSpecs,
      ObjectProvider<MeterRegistry> meterRegistryProvider) {
    this.operationsRepository = operationsRepository;
    this.historyRepository = historyRepository;
    this.entityManager = entityManager;
    this.transactions = transactions;
    this.statsRepository = statsRepository;
    this.statsHistoryRepository = statsHistoryRepository;
    this.metricsRepository = metricsRepository;
    this.analyzerRunner = analyzerRunner;
    this.eventPublisher = eventPublisher;
    this.clusterName = clusterName;
    this.metricSpecs = metricSpecs;
    this.meterRegistryProvider = meterRegistryProvider;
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
      @NonNull List<MetricDto> metrics) {
    return recordCompletion(
        operationId, status, failureReason, Instant.now(), failureStackTrace, metrics);
  }

  private Optional<TableOperationsHistoryDto> recordCompletion(
      String operationId,
      HistoryStatusDto status,
      String failureReason,
      Instant reportedAt,
      String failureStackTrace,
      List<MetricDto> metrics) {
    Optional<TableOperationsRow> current = operationsRepository.findById(operationId);
    if (current.isEmpty() || current.get().getOutcome() != null) {
      return current.map(TableOperationsHistoryDto::fromRow);
    }

    TableOperationsRow row = current.get();
    Instant completedAt = reportedAt.truncatedTo(ChronoUnit.MICROS);
    OperationTypeDto type = OperationTypeDto.fromDb(row.getOperationType());
    boolean succeeded = status == HistoryStatusDto.SUCCESS;
    Instant retryAt =
        analyzerRunner.nextEligibleAt(type, completedAt, succeeded, row.getAttempts()).orElse(null);
    Optional<TableOperationsHistoryDto> result =
        transactions.execute(
            tx -> {
              int recorded =
                  operationsRepository.recordCompletion(
                      operationId,
                      status.toDb(),
                      completedAt,
                      succeeded ? null : boundFailureReason(failureReason),
                      retryAt);
              if (recorded == 0) {
                return Optional.empty();
              }
              TableOperationsRow completed =
                  operationsRepository.findById(operationId).orElseThrow();
              TableOperationsHistoryDto response = TableOperationsHistoryDto.fromRow(completed);
              entityManager.persist(response.toRow());
              historyRepository.flush();
              publishCompletion(completed, type, succeeded ? null : failureStackTrace, metrics);
              return Optional.of(response);
            });
    // A competing completion or deletion won. Read after leaving the conditional update's snapshot.
    return result.or(
        () -> operationsRepository.findById(operationId).map(TableOperationsHistoryDto::fromRow));
  }

  private void publishCompletion(
      TableOperationsRow row,
      OperationTypeDto type,
      String failureStackTrace,
      List<MetricDto> metrics) {
    Map<String, Double> runMetrics = recordMetrics(row, type, metrics);
    eventPublisher.publishEvent(
        OperationEventDto.builder()
            .cluster(clusterName)
            .operationId(row.getId())
            .tableUuid(row.getTableUuid())
            .databaseName(row.getDatabaseName())
            .tableName(row.getTableName())
            .operationType(type.name())
            .eventType(
                row.getOutcome() == HistoryStatus.SUCCESS
                    ? OperationEventDto.EventType.SUCCEEDED
                    : OperationEventDto.EventType.FAILED)
            .eventTime(row.getCompletedAt())
            .jobId(row.getJobId())
            .attempts(row.getAttempts())
            .failureReason(row.getFailureReason())
            .failureStackTrace(boundStackTrace(failureStackTrace))
            .runMetrics(runMetrics)
            .build());
  }

  private Map<String, Double> recordMetrics(
      TableOperationsRow row, OperationTypeDto type, List<MetricDto> metrics) {
    if (metrics.isEmpty()) {
      return null;
    }
    List<TableMetricDto> state = new ArrayList<>();
    Map<String, Double> runMetrics = new LinkedHashMap<>();
    for (MetricDto obs : metrics) {
      if (TableMetrics.isRunMetric(obs.getMetric())) {
        if (obs.getValue() != null) {
          runMetrics.put(TableMetrics.stripRunPrefix(obs.getMetric()), obs.getValue());
        }
      } else if (isValidForRegisteredSeries(row, type, obs)) {
        state.add(enrichMetric(row, type, row.getCompletedAt(), obs));
      }
    }
    if (!state.isEmpty()) {
      metricsRepository.upsertAll(
          state.stream().map(TableMetricDto::toRow).collect(Collectors.toList()));
      eventPublisher.publishEvent(new AfterCommitMetricsListener.TableMetricsCommittedEvent(state));
    }
    return runMetrics.isEmpty() ? null : Collections.unmodifiableMap(runMetrics);
  }

  /**
   * Drop an observation that breaks its registered series' contract (e.g. {@code due_at} not in
   * {@code epoch_ms}) instead of failing the completion. Unregistered metrics pass through.
   */
  private boolean isValidForRegisteredSeries(
      TableOperationsRow row, OperationTypeDto operationType, MetricDto obs) {
    for (TableMetricSpec spec : metricSpecs) {
      if (!spec.getSource().equals(operationType.name())
          || !spec.getMetric().equals(obs.getMetric())) {
        continue;
      }
      Optional<String> violation = spec.violation(obs);
      if (violation.isEmpty()) {
        return true;
      }
      String reason = violation.get();
      meterRegistryProvider.ifAvailable(
          registry ->
              registry
                  .counter(TableMetricSpec.METRIC_VALIDATION_DROPPED, "reason", reason)
                  .increment());
      log.warn(
          "Dropping metric {} (reason={}, unit={}) on operation {}",
          obs.getMetric(),
          reason,
          obs.getUnit(),
          row.getId());
      return false;
    }
    return true;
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

  /**
   * Enforce the {@code failure_reason} column bound server-side. The Spark caller already
   * truncates, but a longer value would otherwise be rejected by MySQL strict mode and fail the
   * completion update, losing the operation's terminal status along with its message.
   */
  private static String boundFailureReason(String failureReason) {
    if (failureReason == null
        || failureReason.length() <= TableOperationsRow.FAILURE_REASON_MAX_LENGTH) {
      return failureReason;
    }
    return failureReason.substring(0, TableOperationsRow.FAILURE_REASON_MAX_LENGTH);
  }

  @Override
  public Optional<TableOperationDto> getTableOperation(String id) {
    return operationsRepository.findById(id).map(TableOperationDto::fromRow);
  }

  // --- TableStatsDto ---

  @Override
  @Transactional
  public TableStatsDto upsertTableStats(TableStatsDto stats) {
    Instant now = Instant.now().truncatedTo(ChronoUnit.MICROS);
    String tableUuid = stats.getTableUuid();

    Optional<TableStatsRow> existingRow = statsRepository.findById(tableUuid);
    TableStatsRow row =
        existingRow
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
            .orElseGet(() -> stats.toBuilder().updatedAt(now).build().toRow());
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

    // 3. Start each freshness window at registration, even if no worker ever reports.
    if (existingRow.isEmpty() && !metricSpecs.isEmpty()) {
      List<TableMetricsRow> seedRows =
          metricSpecs.stream()
              .map(
                  spec ->
                      TableMetricsRow.builder()
                          .tableUuid(tableUuid)
                          .source(spec.getSource())
                          .metric(spec.getMetric())
                          .databaseName(stats.getDatabaseName())
                          .tableName(stats.getTableName())
                          .unit(spec.getUnit())
                          .observedAt(now)
                          .build())
              .collect(Collectors.toList());
      metricsRepository.insertIgnoreAll(seedRows);
    }

    // 4. Non-blocking trigger of commit-driven analysis as upsertTableStats does not need response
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
  @Transactional
  public void deleteTableData(String tableUuid) {
    // Purge only the table's current state: its stats row (so the analyzer stops seeing it), its
    // queued/active operations (so nothing is scheduled for a vanished table), and its current
    // metrics (so dropped tables do not become stale in the MDM exporter). All deletes are
    // idempotent and run in one transaction. History (stats and operations) is kept for historical
    // and offline (CDC) use and ages out by TTL. No analysis is triggered: the table is gone.
    int stats = statsRepository.deleteByTableUuid(tableUuid);
    int operations = operationsRepository.deleteByTableUuid(tableUuid);
    int metrics = metricsRepository.deleteByTableUuid(tableUuid);
    log.info(
        "Deleted current optimizer state for tableUuid {}: stats={}, operations={}, metrics={}",
        tableUuid,
        stats,
        operations,
        metrics);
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
  public TableOperationsHistoryDto appendHistory(TableOperationsHistoryDto history) {
    Instant completedAt =
        history.getCompletedAt() != null ? history.getCompletedAt() : Instant.now();
    Optional<TableOperationsHistoryDto> result =
        recordCompletion(
            history.getId(),
            history.getStatus(),
            history.getFailureReason(),
            completedAt,
            null,
            Collections.emptyList());
    if (result.isPresent()) {
      return result.get();
    }

    // The legacy endpoint also accepts history for operations no longer retained.
    TableOperationsHistoryDto archived =
        history.toBuilder().completedAt(completedAt.truncatedTo(ChronoUnit.MICROS)).build();
    try {
      return transactions.execute(tx -> insertOrReplay(tx, archived).orElse(archived));
    } catch (HistoryInsertFailure failure) {
      return recordedResult(archived.getId(), failure);
    }
  }

  private Optional<TableOperationsHistoryDto> insertOrReplay(
      TransactionStatus tx, TableOperationsHistoryDto result) {
    // Never invalidate a caller's transaction by trying to insert its own result again.
    if (!tx.isNewTransaction()) {
      Optional<TableOperationsHistoryRow> existing = historyRepository.findById(result.getId());
      if (existing.isPresent()) {
        return existing.map(TableOperationsHistoryDto::fromRow);
      }
    }
    try {
      // The ID is assigned, so save() would merge. Flush before updating retry time or metrics.
      entityManager.persist(result.toRow());
      historyRepository.flush();
    } catch (DataIntegrityViolationException | EntityExistsException failure) {
      if (!tx.isNewTransaction()) {
        throw failure;
      }
      throw new HistoryInsertFailure(failure);
    }
    return Optional.empty();
  }

  private TableOperationsHistoryDto recordedResult(
      String operationId, HistoryInsertFailure failure) {
    // Only a result found after rollback proves the failed insert was a replay.
    return historyRepository
        .findById(operationId)
        .map(TableOperationsHistoryDto::fromRow)
        .orElseThrow(() -> failure);
  }

  private static final class HistoryInsertFailure extends DataIntegrityViolationException {
    HistoryInsertFailure(RuntimeException cause) {
      super("Could not insert operation history", cause);
    }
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
