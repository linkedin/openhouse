package com.linkedin.openhouse.optimizer.analyzer;

import com.linkedin.openhouse.optimizer.model.HistoryStatusDto;
import com.linkedin.openhouse.optimizer.model.OperationEventDto;
import com.linkedin.openhouse.optimizer.model.OperationTypeDto;
import com.linkedin.openhouse.optimizer.model.TableDto;
import com.linkedin.openhouse.optimizer.model.TableOperationDto;
import com.linkedin.openhouse.optimizer.repository.TableOperationsRepository;
import com.linkedin.openhouse.optimizer.repository.TableStatsRepository;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.data.domain.Pageable;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

/**
 * Core analysis loop. The single public entry point {@link #analyze(AnalyzeRequest)} takes a filter
 * describing what to evaluate (operation types × database × table, or a single in-memory table for
 * the commit path); every filter dimension is optional and only narrows "analyze everything
 * enabled". Callers never invoke the per-table / per-database workers directly.
 *
 * <p>The most recently created operation carries its own outcome, attempt count and retry time. A
 * late report for an older attempt cannot change the current attempt's cadence.
 */
@Slf4j
@Component
public class AnalyzerRunner {

  private final List<OperationAnalyzer> analyzers;
  private final TableStatsRepository statsRepo;
  private final TableOperationsRepository operationsRepo;
  private final ApplicationEventPublisher eventPublisher;
  private final String clusterId;

  public AnalyzerRunner(
      List<OperationAnalyzer> analyzers,
      TableStatsRepository statsRepo,
      TableOperationsRepository operationsRepo,
      ApplicationEventPublisher eventPublisher,
      @Value("${cluster.name:unknown}") String clusterId) {
    this.analyzers = analyzers;
    this.statsRepo = statsRepo;
    this.operationsRepo = operationsRepo;
    this.eventPublisher = eventPublisher;
    this.clusterId = clusterId;
  }

  /**
   * Unified, filter-driven entry point. Every dimension of {@link AnalyzeRequest} is an optional
   * filter over "analyze everything enabled": an empty request evaluates all registered analyzers
   * across all databases, and each field only narrows that.
   *
   * <p>Dispatch mirrors the two load strategies:
   *
   * <ul>
   *   <li>{@code table} present (commit-driven) &rarr; evaluate just that in-memory table via
   *       {@link #analyzeTable(TableDto, List)}; the DB table scan is skipped.
   *   <li>{@code table} absent (full/filtered scan) &rarr; iterate the selected database(s) one at
   *       a time, delegating each to {@link #analyzeDatabase} so the per-query working set stays
   *       bounded by tables-per-db.
   * </ul>
   */
  public void analyze(AnalyzeRequest request) {
    List<OperationAnalyzer> selected = selectAnalyzers(request.getOperationTypes());
    if (selected.isEmpty()) {
      log.info(
          "No registered analyzer matches operation types {}; nothing to analyze",
          request.getOperationTypes());
      return;
    }
    if (request.getTable().isPresent()) {
      analyzeTable(request.getTable().get(), selected);
      return;
    }
    List<String> dbs =
        request.getDatabaseName().map(List::of).orElseGet(statsRepo::findDistinctDatabaseNames);
    log.info(
        "Analyzing {} across {} database(s) with {} analyzer(s)",
        request.getDatabaseName().orElse("<all databases>"),
        dbs.size(),
        selected.size());
    selected.forEach(
        analyzer ->
            dbs.forEach(
                db ->
                    analyzeDatabase(analyzer, db, request.getTableName(), request.getTableUuid())));
    log.info("Analysis complete for {}", request);
  }

  /** Registered analyzers matching {@code operationTypes}; empty filter selects all of them. */
  private List<OperationAnalyzer> selectAnalyzers(Set<OperationTypeDto> operationTypes) {
    return operationTypes.isEmpty()
        ? analyzers
        : analyzers.stream()
            .filter(a -> operationTypes.contains(a.getOperationType()))
            .collect(Collectors.toList());
  }

  /**
   * Earliest retry time for {@code operationType} after an outcome observed at {@code from}, using
   * that analyzer's cadence policy. Empty if no registered analyzer handles the type. Used by the
   * completion callback to write {@code next_eligible_at} on the operation row.
   */
  public Optional<Instant> nextEligibleAt(
      OperationTypeDto operationType, Instant from, boolean succeeded, int attempts) {
    return analyzers.stream()
        .filter(a -> a.getOperationType() == operationType)
        .findFirst()
        .map(a -> a.nextEligibleAt(from, succeeded, attempts));
  }

  /**
   * Commit-driven worker: evaluate one in-memory table against the given candidate analyzers. The
   * candidates come from the operation-type filter in {@link AnalyzeRequest}; each is additionally
   * passed through the cheap {@link OperationAnalyzer#triggersOnCommit} opt-out, so a commit no
   * candidate cares about skips the DB load entirely. The triggered analyzers share one read.
   *
   * <p>Complements, not replaces, the full-scan path. Because the stats arrive in memory, this
   * cannot miss a brand-new table whose {@code table_stats} row is not yet visible to a
   * fetch-by-uuid. Shares the per-table decision with the full-scan path via {@link
   * #analyze(OperationAnalyzer, TableDto, Optional)}; only the load phase differs (in-memory here,
   * DB query in {@link #analyzeDatabase}).
   */
  private void analyzeTable(TableDto table, List<OperationAnalyzer> candidates) {
    log.info(
        "Commit-driven analyze for table {}.{} (uuid={})",
        table.getDatabaseName(),
        table.getTableId(),
        table.getTableUuid());
    List<OperationAnalyzer> triggered =
        candidates.stream()
            .filter(analyzer -> analyzer.triggersOnCommit(table))
            .collect(Collectors.toList());
    if (triggered.isEmpty()) {
      log.debug(
          "No analyzer triggered by commit to {}.{}; skipping",
          table.getDatabaseName(),
          table.getTableId());
      return;
    }
    Map<OperationTypeDto, TableOperationDto> currentOps = loadCurrentOpsForTable(table);
    triggered.forEach(
        analyzer ->
            analyze(
                analyzer, table, Optional.ofNullable(currentOps.get(analyzer.getOperationType()))));
  }

  /** All active operations for a single table, keyed by operation type (most-recent per type). */
  private Map<OperationTypeDto, TableOperationDto> loadCurrentOpsForTable(TableDto table) {
    return operationsRepo
        .find(
            Optional.empty(),
            Optional.empty(),
            Optional.of(table.getTableUuid()),
            Optional.of(table.getDatabaseName()),
            Optional.of(table.getTableId()),
            Optional.empty(),
            Optional.empty(),
            Pageable.unpaged())
        .stream()
        .filter(e -> e.getTableUuid() != null)
        .map(TableOperationDto::fromRow)
        .collect(
            Collectors.toMap(
                TableOperationDto::getOperationType, op -> op, TableOperationDto::mostRecent));
  }

  @Transactional
  void analyzeDatabase(
      OperationAnalyzer analyzer,
      String databaseName,
      Optional<String> tableName,
      Optional<String> tableUuid) {

    // A partial operations map would make a missing page look like unscheduled work.
    Map<String, TableOperationDto> currentOps =
        operationsRepo
            .find(
                Optional.of(analyzer.getOperationType().toDb()),
                Optional.empty(),
                tableUuid,
                Optional.of(databaseName),
                tableName,
                Optional.empty(),
                Optional.empty(),
                Pageable.unpaged())
            .stream()
            .filter(e -> e.getTableUuid() != null)
            .map(TableOperationDto::fromRow)
            .collect(
                Collectors.toMap(
                    TableOperationDto::getTableUuid, op -> op, TableOperationDto::mostRecent));

    List<TableDto> tables =
        statsRepo.find(Optional.of(databaseName), tableName, tableUuid, Pageable.unpaged()).stream()
            .filter(row -> row.getTableUuid() != null)
            .map(TableDto::fromRow)
            .collect(Collectors.toList());

    long created =
        tables.stream()
            .filter(
                table ->
                    analyze(
                        analyzer, table, Optional.ofNullable(currentOps.get(table.getTableUuid()))))
            .count();
    log.info(
        "Finished analyzing Database {}: created {} PENDING {} operation(s)",
        databaseName,
        created,
        analyzer.getOperationType());
  }

  /** Shared by commit-driven and full-scan analysis. Returns whether a PENDING op was created. */
  private boolean analyze(
      OperationAnalyzer analyzer, TableDto table, Optional<TableOperationDto> currentOp) {
    if (!table.isPrimary() && !analyzer.runsOnReplica()) {
      // Replica tables mirror their primary; skip any operation that would change the replica's
      // committed metadata/snapshots (e.g. snapshot expiration) on both the commit-driven and
      // full-scan paths. Operations safe on a replica (stats collection, OFD) override
      // runsOnReplica() and are not skipped here.
      log.debug(
          "Skipping {} for non-primary (replica) table {}.{} (uuid={})",
          analyzer.getOperationType(),
          table.getDatabaseName(),
          table.getTableId(),
          table.getTableUuid());
      return false;
    }
    if (!analyzer.isEnabled(table)) {
      return false;
    }
    if (currentOp.isPresent() && analyzer.isActiveOpTimedOut(currentOp.get())) {
      recordExpiryBackoff(analyzer, currentOp.get());
      // A lost update means this pass saw stale state, not that a retry is due.
      return false;
    }
    if (!analyzer.shouldSchedule(table, currentOp)) {
      return false;
    }
    int attempts =
        currentOp
            .filter(op -> op.getOutcome() != HistoryStatusDto.SUCCESS)
            .map(TableOperationDto::getAttempts)
            .orElse(0);
    return createPending(analyzer, table, attempts + 1);
  }

  private void recordExpiryBackoff(OperationAnalyzer analyzer, TableOperationDto op) {
    Instant timedOutAt = Instant.now();
    Instant retryAt = analyzer.nextEligibleAt(timedOutAt, false, op.getAttempts());
    if (operationsRepo.recordExpiry(op.getId(), op.getScheduledAt(), op.getJobId(), retryAt) == 0) {
      return;
    }
    log.info("Operation {} timed out; backing off retry until {}", op.getId(), retryAt);
    // A failed request already has a LAUNCH_FAILED diagnostic, not a second timed-out job.
    if (op.getJobId() == null) {
      return;
    }
    eventPublisher.publishEvent(
        OperationEventDto.builder()
            .cluster(clusterId)
            .operationId(op.getId())
            .tableUuid(op.getTableUuid())
            .databaseName(op.getDatabaseName())
            .tableName(op.getTableName())
            .operationType(op.getOperationType().name())
            .eventType(OperationEventDto.EventType.TIMED_OUT)
            .eventTime(timedOutAt)
            .jobId(op.getJobId())
            .attempts(op.getAttempts())
            .failureReason("Operation timed out without callback after stale deadline")
            .build());
  }

  /**
   * Persist one PENDING operation, isolating failures so a single bad table never aborts the rest
   * of the pass; the next pass retries it. Returns whether the save succeeded.
   */
  private boolean createPending(OperationAnalyzer analyzer, TableDto table, int attempts) {
    try {
      operationsRepo.save(
          TableOperationDto.pending(table, analyzer.getOperationType(), attempts).toRow());
      log.debug(
          "Created PENDING {} operation for table {}.{}",
          analyzer.getOperationType(),
          table.getDatabaseName(),
          table.getTableId());
      return true;
    } catch (RuntimeException e) {
      // One bad table should not abort the rest of the database. Log and continue; the next
      // analyzer pass will retry for any table whose save failed here.
      log.error(
          "Failed to create PENDING {} operation for table {}.{}: {}",
          analyzer.getOperationType(),
          table.getDatabaseName(),
          table.getTableId(),
          e.toString(),
          e);
      return false;
    }
  }
}
