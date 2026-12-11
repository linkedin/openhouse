package com.linkedin.openhouse.optimizer.analyzer;

import com.linkedin.openhouse.optimizer.model.HistoryStatusDto;
import com.linkedin.openhouse.optimizer.model.OperationEventDto;
import com.linkedin.openhouse.optimizer.model.OperationTypeDto;
import com.linkedin.openhouse.optimizer.model.TableDto;
import com.linkedin.openhouse.optimizer.model.TableOperationDto;
import com.linkedin.openhouse.optimizer.model.TableOperationsHistoryDto;
import com.linkedin.openhouse.optimizer.observation.ObservationProperties;
import com.linkedin.openhouse.optimizer.observation.OperationEventPublisher;
import com.linkedin.openhouse.optimizer.repository.TableOperationsHistoryRepository;
import com.linkedin.openhouse.optimizer.repository.TableOperationsRepository;
import com.linkedin.openhouse.optimizer.repository.TableStatsRepository;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Pageable;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

/**
 * Core analysis loop. The single public entry point {@link #analyze(AnalyzeRequest)} takes a filter
 * describing what to evaluate (operation types × database × table, or a single in-memory table for
 * the commit path); every filter dimension is optional and only narrows "analyze everything
 * enabled". Callers never invoke the per-table / per-database workers directly.
 *
 * <p>Both sides of the join — current operations and latest history per (table, type) — are loaded
 * into maps once per database before the table loop. This is correct at small scale (≤~100k
 * tables); past that the per-db query shape and projection need further tuning.
 *
 * <p>The per-db working-set upper bound is not yet empirically validated.
 */
@Slf4j
@Component
public class AnalyzerRunner {

  /**
   * Maximum number of recent submissions the per-table retry backoff inspects to measure the
   * consecutive non-success streak. This is a <i>look-back bound, not a retry limit</i>: retries
   * continue indefinitely at the backed-off cadence and never give up after N attempts. The streak
   * only sets the backoff exponent, and that backoff reaches its {@code failure-backoff-max}
   * ceiling after a handful of failures (e.g. ~5 with a 1h base and a 21h cap), so inspecting
   * further back than this cannot change the computed interval.
   */
  private static final int FAILURE_STREAK_WINDOW = 10;

  private final List<OperationAnalyzer> analyzers;
  private final TableStatsRepository statsRepo;
  private final TableOperationsRepository operationsRepo;
  private final TableOperationsHistoryRepository historyRepo;
  private final OperationEventPublisher eventPublisher;
  private final String clusterId;

  @Autowired
  public AnalyzerRunner(
      List<OperationAnalyzer> analyzers,
      TableStatsRepository statsRepo,
      TableOperationsRepository operationsRepo,
      TableOperationsHistoryRepository historyRepo,
      ObjectProvider<OperationEventPublisher> eventPublisherProvider,
      ObjectProvider<ObservationProperties> observationPropertiesProvider) {
    this(
        analyzers,
        statsRepo,
        operationsRepo,
        historyRepo,
        eventPublisherProvider.getIfAvailable(() -> OperationEventPublisher.NOOP),
        observationPropertiesProvider.getIfAvailable(ObservationProperties::new).getClusterId());
  }

  public AnalyzerRunner(
      List<OperationAnalyzer> analyzers,
      TableStatsRepository statsRepo,
      TableOperationsRepository operationsRepo,
      TableOperationsHistoryRepository historyRepo) {
    this(
        analyzers, statsRepo, operationsRepo, historyRepo, OperationEventPublisher.NOOP, "default");
  }

  public AnalyzerRunner(
      List<OperationAnalyzer> analyzers,
      TableStatsRepository statsRepo,
      TableOperationsRepository operationsRepo,
      TableOperationsHistoryRepository historyRepo,
      OperationEventPublisher eventPublisher,
      String clusterId) {
    this.analyzers = analyzers;
    this.statsRepo = statsRepo;
    this.operationsRepo = operationsRepo;
    this.historyRepo = historyRepo;
    this.eventPublisher = eventPublisher != null ? eventPublisher : OperationEventPublisher.NOOP;
    this.clusterId = clusterId != null ? clusterId : "default";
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
   * candidate cares about skips the DB loads entirely. The table's current operations and latest
   * history are each loaded once and shared across the triggered analyzers.
   *
   * <p>Complements, not replaces, the full-scan path. Because the stats arrive in memory, this
   * cannot miss a brand-new table whose {@code table_stats} row is not yet visible to a
   * fetch-by-uuid. Shares the per-table decision with the full-scan path via {@link
   * #analyze(OperationAnalyzer, TableDto, Optional, Optional)}; only the load phase differs
   * (in-memory here, DB query in {@link #analyzeDatabase}).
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
    Map<OperationTypeDto, TableOperationsHistoryDto> latestHistory =
        loadLatestHistoryForTable(table);
    triggered.forEach(
        analyzer ->
            analyze(
                analyzer,
                table,
                Optional.ofNullable(currentOps.get(analyzer.getOperationType())),
                Optional.ofNullable(latestHistory.get(analyzer.getOperationType()))));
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

  /** Latest completed history entry per operation type for a single table. */
  private Map<OperationTypeDto, TableOperationsHistoryDto> loadLatestHistoryForTable(
      TableDto table) {
    return historyRepo.find(table.getTableUuid(), Pageable.unpaged()).stream()
        .filter(r -> r.getTableUuid() != null)
        .map(TableOperationsHistoryDto::fromRow)
        .collect(
            Collectors.toMap(
                TableOperationsHistoryDto::getOperationType,
                h -> h,
                TableOperationsHistoryDto::after));
  }

  @Transactional
  void analyzeDatabase(
      OperationAnalyzer analyzer,
      String databaseName,
      Optional<String> tableName,
      Optional<String> tableUuid) {

    // Load the three join inputs unbounded for this database. Aligned page-by-page pagination on
    // these maps would leave keys in one map's page mismatched with the others' — a table whose
    // op/history happens to fall in a different page would be misread as "no current op / no
    // history" and trigger duplicate scheduling. Correctness requires the maps to be complete
    // relative to the tables being processed; the working set is bounded by tables-in-db, not by
    // any per-cycle cap.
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

    Map<String, TableOperationsHistoryDto> latestHistory =
        historyRepo.findLatest(analyzer.getOperationType().toDb(), Pageable.unpaged()).stream()
            .filter(r -> r.getTableUuid() != null)
            .map(TableOperationsHistoryDto::fromRow)
            .collect(
                Collectors.toMap(
                    TableOperationsHistoryDto::getTableUuid,
                    h -> h,
                    TableOperationsHistoryDto::after));

    List<TableDto> tables =
        statsRepo.find(Optional.of(databaseName), tableName, tableUuid, Pageable.unpaged()).stream()
            .filter(row -> row.getTableUuid() != null)
            .map(TableDto::fromRow)
            .collect(Collectors.toList());

    /*
     * Process phase: for each table in this database, run the shared decision via analyze(...)
     * using the current op and latest-history maps loaded above. The full-scan path differs from
     * the commit-driven path only in this load phase; the decision is identical.
     */
    long created =
        tables.stream()
            .filter(
                table ->
                    analyze(
                        analyzer,
                        table,
                        Optional.ofNullable(currentOps.get(table.getTableUuid())),
                        Optional.ofNullable(latestHistory.get(table.getTableUuid()))))
            .count();
    log.info(
        "Finished analyzing Database {}: created {} PENDING {} operation(s)",
        databaseName,
        created,
        analyzer.getOperationType());
  }

  /**
   * Process phase (shared by the commit-driven {@link #analyzeTable} and the full-scan {@link
   * #analyzeDatabase}): evaluate one {@code (analyzer, table)} against the table's already-loaded
   * current operation and latest history, and persist a PENDING operation when it is due. Keeping
   * this phase separate from the load phase lets the commit path reuse the in-memory stats while
   * sharing the identical opt-in / active-op / cadence decision. Returns whether a PENDING op was
   * created.
   *
   * <p>Named for what it does — analyze and record a PENDING recommendation; it does <i>not</i>
   * schedule a job (the scheduler claims PENDING rows and submits jobs).
   */
  private boolean analyze(
      OperationAnalyzer analyzer,
      TableDto table,
      Optional<TableOperationDto> currentOp,
      Optional<TableOperationsHistoryDto> latestHistory) {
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
    if (recordExpiryBackoff(analyzer, currentOp)) {
      // The active op just timed out with no reported outcome; we wrote its retry backoff on this
      // pass and defer. The gate picks it up once next_eligible_at elapses.
      return false;
    }
    int consecutiveFailures = countConsecutiveNonSuccess(table, analyzer, currentOp, latestHistory);
    if (!analyzer.shouldSchedule(table, currentOp, latestHistory, consecutiveFailures)) {
      return false;
    }
    return createPending(analyzer, table, nextAttempts(currentOp, latestHistory));
  }

  /**
   * Writes the retry backoff for a dead/missed job: a submitted op that crossed the stale-timeout
   * without ever reporting a terminal outcome never got an {@code next_eligible_at} written by the
   * completion callback, so its retry would fire immediately on timeout. Write the failure backoff
   * here — the same interval a reported failure would get — so the dead job backs off like any
   * other failure. No-op unless the op is timed out and has no {@code next_eligible_at} yet.
   * Returns whether a backoff was written.
   */
  private boolean recordExpiryBackoff(
      OperationAnalyzer analyzer, Optional<TableOperationDto> currentOp) {
    if (currentOp.isEmpty()) {
      return false;
    }
    TableOperationDto op = currentOp.get();
    if (op.getNextEligibleAt() != null || !analyzer.isActiveOpTimedOut(op)) {
      return false;
    }
    Instant timedOutAt = Instant.now();
    Instant nextEligibleAt = analyzer.nextEligibleAt(timedOutAt, false, op.getAttempts());
    operationsRepo.save(op.toRow().toBuilder().nextEligibleAt(nextEligibleAt).build());
    log.info(
        "Operation {} for table {}.{} timed out without reporting; backing off retry until {}",
        op.getId(),
        op.getDatabaseName(),
        op.getTableName(),
        nextEligibleAt);
    eventPublisher.publish(
        OperationEventDto.builder()
            .cluster(clusterId)
            .operationId(op.getId())
            .tableUuid(op.getTableUuid())
            .databaseName(op.getDatabaseName())
            .tableName(op.getTableName())
            .scope(op.getOperationType().name())
            .eventType(OperationEventDto.EventType.TIMED_OUT)
            .eventTime(timedOutAt)
            .jobId(op.getJobId())
            .attempts(op.getAttempts())
            .failureReason("Operation timed out without callback after stale deadline")
            .build());
    return true;
  }

  /**
   * Attempt number for the next PENDING: reset to 1 when the latest run succeeded, otherwise one
   * past the prior attempt (carried forward on the operation row). Maintained independently of the
   * history windows so a recorded success can't be miscounted.
   */
  private static int nextAttempts(
      Optional<TableOperationDto> currentOp, Optional<TableOperationsHistoryDto> latestHistory) {
    boolean lastSucceeded =
        latestHistory.map(h -> h.getStatus() == HistoryStatusDto.SUCCESS).orElse(false);
    int prior = lastSucceeded ? 0 : currentOp.map(TableOperationDto::getAttempts).orElse(0);
    return prior + 1;
  }

  /**
   * Count the table's current consecutive non-success streak for {@code operationType}, newest
   * first, stopping at the first success. A "non-success" is any submitted job that did not reach
   * SUCCESS — an explicitly FAILED history entry or a <i>logical timeout</i> (a submitted op past
   * the stale-timeout with no history, i.e. it never reported back). Nothing is persisted: the
   * timeout is derived at read time, so a late callback simply writes its real outcome and resets
   * the streak on the next pass.
   *
   * <p>Lazy: healthy tables (latest history SUCCESS and no timed-out active op) return {@code 0}
   * with no extra read. Only a non-healthy table pays for the recent-submissions / recent-history
   * windows. Because a table has at most one active op at a time, recent submissions ordered by
   * {@code scheduledAt} are the outcome sequence; each submission's result comes from its same-id
   * history row.
   */
  private int countConsecutiveNonSuccess(
      TableDto table,
      OperationAnalyzer analyzer,
      Optional<TableOperationDto> currentOp,
      Optional<TableOperationsHistoryDto> latestHistory) {
    boolean latestNonSuccess =
        latestHistory.map(h -> h.getStatus() != HistoryStatusDto.SUCCESS).orElse(false);
    boolean activeOpTimedOut = currentOp.map(analyzer::isActiveOpTimedOut).orElse(false);
    if (!latestNonSuccess && !activeOpTimedOut) {
      return 0;
    }

    OperationTypeDto operationType = analyzer.getOperationType();
    Map<String, HistoryStatusDto> statusByOpId =
        historyRepo
            .findRecent(
                table.getTableUuid(),
                operationType.toDb(),
                PageRequest.of(0, FAILURE_STREAK_WINDOW))
            .stream()
            .map(TableOperationsHistoryDto::fromRow)
            .collect(
                Collectors.toMap(
                    TableOperationsHistoryDto::getId,
                    TableOperationsHistoryDto::getStatus,
                    (a, b) -> a));

    int streak = 0;
    for (TableOperationDto submission :
        operationsRepo
            .findRecentSubmissions(
                table.getTableUuid(),
                operationType.toDb(),
                PageRequest.of(0, FAILURE_STREAK_WINDOW))
            .stream()
            .map(TableOperationDto::fromRow)
            .collect(Collectors.toList())) {
      HistoryStatusDto outcome = statusByOpId.get(submission.getId());
      if (outcome == HistoryStatusDto.SUCCESS) {
        break;
      }
      if (outcome == HistoryStatusDto.FAILED || analyzer.isActiveOpTimedOut(submission)) {
        streak++;
      }
      // Otherwise the submission is still in-flight (no history, not yet timed out): skip it and
      // keep walking older submissions.
    }
    return streak;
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
