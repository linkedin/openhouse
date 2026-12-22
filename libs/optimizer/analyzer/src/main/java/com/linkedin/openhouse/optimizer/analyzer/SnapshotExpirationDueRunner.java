package com.linkedin.openhouse.optimizer.analyzer;

import com.linkedin.openhouse.optimizer.db.SnapshotExpirationRow;
import com.linkedin.openhouse.optimizer.db.TableStatsRow;
import com.linkedin.openhouse.optimizer.model.OperationTypeDto;
import com.linkedin.openhouse.optimizer.model.SnapshotExpirationDto;
import com.linkedin.openhouse.optimizer.model.TableDto;
import com.linkedin.openhouse.optimizer.repository.SnapshotExpirationRepository;
import com.linkedin.openhouse.optimizer.repository.TableStatsRepository;
import java.time.Instant;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.data.domain.PageRequest;
import org.springframework.stereotype.Component;

/**
 * Evaluates snapshot expiration for every table whose work is due, whether or not it committed.
 *
 * <p>A commit evaluates its table at once. This pass covers the rest: tables whose recorded due
 * time passed without a commit, and tables still due after a run that was deferred or failed. It
 * reads only tables with due work and evaluates those in databases the optimizer owns, so its cost
 * grows with the number of due tables.
 */
@Slf4j
@Component
@ConditionalOnProperty(
    name = "analyzer.snapshot-expiration.enabled",
    havingValue = "true",
    matchIfMissing = false)
public class SnapshotExpirationDueRunner {
  private final SnapshotExpirationRepository assessments;
  private final TableStatsRepository statsRepo;
  private final AnalyzerRunner analyzerRunner;
  private final SnapshotExpirationAnalyzer analyzer;
  private final int pageSize;

  @Autowired
  public SnapshotExpirationDueRunner(
      SnapshotExpirationRepository assessments,
      TableStatsRepository statsRepo,
      AnalyzerRunner analyzerRunner,
      SnapshotExpirationAnalyzer analyzer) {
    this(assessments, statsRepo, analyzerRunner, analyzer, 1000);
  }

  SnapshotExpirationDueRunner(
      SnapshotExpirationRepository assessments,
      TableStatsRepository statsRepo,
      AnalyzerRunner analyzerRunner,
      SnapshotExpirationAnalyzer analyzer,
      int pageSize) {
    this.assessments = assessments;
    this.statsRepo = statsRepo;
    this.analyzerRunner = analyzerRunner;
    this.analyzer = analyzer;
    this.pageSize = pageSize;
  }

  /**
   * Evaluates every table in an owned database that is due at {@code now}. Returns how many due
   * tables were evaluated.
   */
  public int run(Instant now) {
    int evaluated = 0;
    String afterTableUuid = "";
    List<SnapshotExpirationRow> page;
    do {
      page = assessments.findDue(now, afterTableUuid, PageRequest.of(0, pageSize));
      evaluated +=
          evaluate(
              page.stream()
                  .filter(row -> analyzer.owns(row.getDatabaseName()))
                  .collect(Collectors.toList()));
      afterTableUuid = page.isEmpty() ? afterTableUuid : page.get(page.size() - 1).getTableUuid();
    } while (page.size() == pageSize);
    log.info("Evaluated snapshot expiration for {} due table(s)", evaluated);
    return evaluated;
  }

  private int evaluate(List<SnapshotExpirationRow> due) {
    Map<String, TableStatsRow> statsByUuid =
        statsRepo
            .findAllById(
                due.stream().map(SnapshotExpirationRow::getTableUuid).collect(Collectors.toList()))
            .stream()
            .collect(Collectors.toMap(TableStatsRow::getTableUuid, Function.identity()));
    due.stream()
        .filter(row -> !statsByUuid.containsKey(row.getTableUuid()))
        .forEach(
            row ->
                log.warn(
                    "Snapshot expiration is due for {}.{} (uuid={}) but the table has no stats row",
                    row.getDatabaseName(),
                    row.getTableName(),
                    row.getTableUuid()));
    List<TableDto> tables =
        due.stream()
            .filter(row -> statsByUuid.containsKey(row.getTableUuid()))
            .map(
                row ->
                    TableDto.fromRow(statsByUuid.get(row.getTableUuid()))
                        .withSnapshotExpiration(SnapshotExpirationDto.fromRow(row)))
            .collect(Collectors.toList());
    tables.forEach(
        table ->
            analyzerRunner.analyze(
                AnalyzeRequest.builder()
                    .table(table)
                    .operationTypes(Collections.singleton(OperationTypeDto.SNAPSHOT_EXPIRATION))
                    .build()));
    return tables.size();
  }
}
