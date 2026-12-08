package com.linkedin.openhouse.optimizer.repository;

import com.linkedin.openhouse.optimizer.db.OperationType;
import com.linkedin.openhouse.optimizer.db.TableObservationId;
import com.linkedin.openhouse.optimizer.db.TableObservationsRow;
import java.time.Instant;
import java.util.List;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.transaction.annotation.Transactional;

/** Spring Data JPA repository for {@code table_observations} rows in the optimizer DB. */
public interface TableObservationsRepository
    extends JpaRepository<TableObservationsRow, TableObservationId> {

  /** Return all latest observations for {@code tableUuid}. */
  List<TableObservationsRow> findByTableUuid(String tableUuid);

  /** Return all latest observations for {@code (tableUuid, operationType)}. */
  List<TableObservationsRow> findByTableUuidAndOperationType(
      String tableUuid, OperationType operationType);

  /**
   * Delete all observations for {@code tableUuid}. Used when a table is dropped so stale rows do
   * not linger in the exporter's denominator.
   */
  @Transactional
  @Modifying(flushAutomatically = true, clearAutomatically = true)
  @Query("DELETE FROM TableObservationsRow r WHERE r.tableUuid = :tableUuid")
  int deleteByTableUuid(@Param("tableUuid") String tableUuid);

  /**
   * Index-only aggregate over {@code idx_tobs_export (operation_type, metric, observed_at, value)}
   * for rules where {@code value <= threshold} is good.
   */
  @Query(
      "SELECT "
          + "COALESCE(SUM(CASE WHEN r.observedAt < :freshnessCutoff THEN 1L ELSE 0L END), 0L) AS staleCount, "
          + "COALESCE(SUM(CASE WHEN r.observedAt >= :freshnessCutoff AND (r.value IS NULL OR r.value > :threshold) THEN 1L ELSE 0L END), 0L) AS badCount, "
          + "COALESCE(SUM(CASE WHEN r.observedAt >= :freshnessCutoff AND r.value IS NOT NULL AND r.value <= :threshold THEN 1L ELSE 0L END), 0L) AS goodCount, "
          + "COALESCE(SUM(CASE WHEN r.observedAt >= :freshnessCutoff AND r.value IS NOT NULL THEN r.value ELSE 0.0 END), 0.0) AS freshSum "
          + "FROM TableObservationsRow r "
          + "WHERE r.operationType = :operationType AND r.metric = :metric")
  MetricSummary summarizeLte(
      @Param("operationType") OperationType operationType,
      @Param("metric") String metric,
      @Param("freshnessCutoff") Instant freshnessCutoff,
      @Param("threshold") double threshold);

  /**
   * Index-only aggregate over {@code idx_tobs_export (operation_type, metric, observed_at, value)}
   * for rules where {@code value >= threshold} is good (e.g. ratio/efficiency metrics).
   */
  @Query(
      "SELECT "
          + "COALESCE(SUM(CASE WHEN r.observedAt < :freshnessCutoff THEN 1L ELSE 0L END), 0L) AS staleCount, "
          + "COALESCE(SUM(CASE WHEN r.observedAt >= :freshnessCutoff AND (r.value IS NULL OR r.value < :threshold) THEN 1L ELSE 0L END), 0L) AS badCount, "
          + "COALESCE(SUM(CASE WHEN r.observedAt >= :freshnessCutoff AND r.value IS NOT NULL AND r.value >= :threshold THEN 1L ELSE 0L END), 0L) AS goodCount, "
          + "COALESCE(SUM(CASE WHEN r.observedAt >= :freshnessCutoff AND r.value IS NOT NULL THEN r.value ELSE 0.0 END), 0.0) AS freshSum "
          + "FROM TableObservationsRow r "
          + "WHERE r.operationType = :operationType AND r.metric = :metric")
  MetricSummary summarizeGte(
      @Param("operationType") OperationType operationType,
      @Param("metric") String metric,
      @Param("freshnessCutoff") Instant freshnessCutoff,
      @Param("threshold") double threshold);

  /**
   * Index-only aggregate over {@code idx_tobs_export (operation_type, metric, observed_at, value)}
   * for aggregate-only rules (no good/bad threshold yet; tracks freshness and fresh value sum).
   */
  @Query(
      "SELECT "
          + "COALESCE(SUM(CASE WHEN r.observedAt < :freshnessCutoff THEN 1L ELSE 0L END), 0L) AS staleCount, "
          + "0L AS badCount, "
          + "0L AS goodCount, "
          + "COALESCE(SUM(CASE WHEN r.observedAt >= :freshnessCutoff AND r.value IS NOT NULL THEN r.value ELSE 0.0 END), 0.0) AS freshSum "
          + "FROM TableObservationsRow r "
          + "WHERE r.operationType = :operationType AND r.metric = :metric")
  MetricSummary summarizeAggregate(
      @Param("operationType") OperationType operationType,
      @Param("metric") String metric,
      @Param("freshnessCutoff") Instant freshnessCutoff);

  /**
   * Projection returned by {@link #summarizeLte}, {@link #summarizeGte}, and {@link
   * #summarizeAggregate}.
   */
  interface MetricSummary {
    long getStaleCount();

    long getBadCount();

    long getGoodCount();

    double getFreshSum();
  }
}
