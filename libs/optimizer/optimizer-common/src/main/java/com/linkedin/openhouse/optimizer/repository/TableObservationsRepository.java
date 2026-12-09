package com.linkedin.openhouse.optimizer.repository;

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

  /** Return all latest observations for {@code (tableUuid, scope)}. */
  List<TableObservationsRow> findByTableUuidAndScope(String tableUuid, String scope);

  /**
   * Delete all observations for {@code tableUuid}. Used when a table is dropped so stale rows do
   * not linger in the exporter's denominator.
   */
  @Transactional
  @Modifying(flushAutomatically = true, clearAutomatically = true)
  @Query("DELETE FROM TableObservationsRow r WHERE r.tableUuid = :tableUuid")
  int deleteByTableUuid(@Param("tableUuid") String tableUuid);

  /**
   * Index-only aggregate over {@code idx_table_observations_export (scope, metric, observed_at,
   * value)} for {@code due_at} epoch-ms metrics. Returns cumulative counts of fresh tables whose
   * overdue age ({@code now - value}) is within each fixed bucket boundary ({@code null} counts as
   * caught up in {@code le0Count}), alongside {@code totalCount}, {@code staleCount}, {@code
   * brokenCount} ({@code value <= 0}), and live total overdue milliseconds ({@code freshSum}).
   */
  @Query(
      "SELECT "
          + "COUNT(r) AS totalCount, "
          + "COALESCE(SUM(CASE WHEN r.observedAt < :freshnessCutoff THEN 1L ELSE 0L END), 0L) AS staleCount, "
          + "COALESCE(SUM(CASE WHEN r.observedAt >= :freshnessCutoff AND r.value IS NOT NULL AND r.value <= 0.0 THEN 1L ELSE 0L END), 0L) AS brokenCount, "
          + "COALESCE(SUM(CASE WHEN r.observedAt >= :freshnessCutoff AND (r.value IS NULL OR r.value >= :cut0) THEN 1L ELSE 0L END), 0L) AS le0Count, "
          + "COALESCE(SUM(CASE WHEN r.observedAt >= :freshnessCutoff AND (r.value IS NULL OR r.value >= :cut1h) THEN 1L ELSE 0L END), 0L) AS le1hCount, "
          + "COALESCE(SUM(CASE WHEN r.observedAt >= :freshnessCutoff AND (r.value IS NULL OR r.value >= :cut6h) THEN 1L ELSE 0L END), 0L) AS le6hCount, "
          + "COALESCE(SUM(CASE WHEN r.observedAt >= :freshnessCutoff AND (r.value IS NULL OR r.value >= :cut12h) THEN 1L ELSE 0L END), 0L) AS le12hCount, "
          + "COALESCE(SUM(CASE WHEN r.observedAt >= :freshnessCutoff AND (r.value IS NULL OR r.value >= :cut24h) THEN 1L ELSE 0L END), 0L) AS le24hCount, "
          + "COALESCE(SUM(CASE WHEN r.observedAt >= :freshnessCutoff AND (r.value IS NULL OR r.value >= :cut48h) THEN 1L ELSE 0L END), 0L) AS le48hCount, "
          + "COALESCE(SUM(CASE WHEN r.observedAt >= :freshnessCutoff AND (r.value IS NULL OR r.value >= :cut72h) THEN 1L ELSE 0L END), 0L) AS le72hCount, "
          + "COALESCE(SUM(CASE WHEN r.observedAt >= :freshnessCutoff AND (r.value IS NULL OR r.value >= :cut7d) THEN 1L ELSE 0L END), 0L) AS le7dCount, "
          + "COALESCE(SUM(CASE WHEN r.observedAt >= :freshnessCutoff AND (r.value IS NULL OR r.value >= :cut14d) THEN 1L ELSE 0L END), 0L) AS le14dCount, "
          + "COALESCE(SUM(CASE WHEN r.observedAt >= :freshnessCutoff AND r.value IS NOT NULL AND r.value > 0.0 AND r.value < :cut0 THEN (:cut0 - r.value) ELSE 0.0 END), 0.0) AS freshSum "
          + "FROM TableObservationsRow r "
          + "WHERE r.scope = :scope AND r.metric = :metric")
  AgeBucketSummary summarizeAgeBuckets(
      @Param("scope") String scope,
      @Param("metric") String metric,
      @Param("freshnessCutoff") Instant freshnessCutoff,
      @Param("cut0") double cut0,
      @Param("cut1h") double cut1h,
      @Param("cut6h") double cut6h,
      @Param("cut12h") double cut12h,
      @Param("cut24h") double cut24h,
      @Param("cut48h") double cut48h,
      @Param("cut72h") double cut72h,
      @Param("cut7d") double cut7d,
      @Param("cut14d") double cut14d);

  /**
   * Index-only aggregate over {@code idx_table_observations_export (scope, metric, observed_at,
   * value)} for rules where {@code value <= threshold} is good.
   */
  @Query(
      "SELECT "
          + "COALESCE(SUM(CASE WHEN r.observedAt < :freshnessCutoff THEN 1L ELSE 0L END), 0L) AS staleCount, "
          + "COALESCE(SUM(CASE WHEN r.observedAt >= :freshnessCutoff AND (r.value IS NULL OR r.value > :threshold) THEN 1L ELSE 0L END), 0L) AS badCount, "
          + "COALESCE(SUM(CASE WHEN r.observedAt >= :freshnessCutoff AND r.value IS NOT NULL AND r.value <= :threshold THEN 1L ELSE 0L END), 0L) AS goodCount, "
          + "COALESCE(SUM(CASE WHEN r.observedAt >= :freshnessCutoff AND r.value IS NOT NULL THEN r.value ELSE 0.0 END), 0.0) AS freshSum "
          + "FROM TableObservationsRow r "
          + "WHERE r.scope = :scope AND r.metric = :metric")
  MetricSummary summarizeLte(
      @Param("scope") String scope,
      @Param("metric") String metric,
      @Param("freshnessCutoff") Instant freshnessCutoff,
      @Param("threshold") double threshold);

  /**
   * Index-only aggregate over {@code idx_table_observations_export (scope, metric, observed_at,
   * value)} for rules where {@code value >= threshold} is good (e.g. ratio/efficiency metrics).
   */
  @Query(
      "SELECT "
          + "COALESCE(SUM(CASE WHEN r.observedAt < :freshnessCutoff THEN 1L ELSE 0L END), 0L) AS staleCount, "
          + "COALESCE(SUM(CASE WHEN r.observedAt >= :freshnessCutoff AND (r.value IS NULL OR r.value < :threshold) THEN 1L ELSE 0L END), 0L) AS badCount, "
          + "COALESCE(SUM(CASE WHEN r.observedAt >= :freshnessCutoff AND r.value IS NOT NULL AND r.value >= :threshold THEN 1L ELSE 0L END), 0L) AS goodCount, "
          + "COALESCE(SUM(CASE WHEN r.observedAt >= :freshnessCutoff AND r.value IS NOT NULL THEN r.value ELSE 0.0 END), 0.0) AS freshSum "
          + "FROM TableObservationsRow r "
          + "WHERE r.scope = :scope AND r.metric = :metric")
  MetricSummary summarizeGte(
      @Param("scope") String scope,
      @Param("metric") String metric,
      @Param("freshnessCutoff") Instant freshnessCutoff,
      @Param("threshold") double threshold);

  /**
   * Index-only aggregate over {@code idx_table_observations_export (scope, metric, observed_at,
   * value)} for aggregate-only rules (no good/bad threshold yet; tracks freshness and fresh value
   * sum).
   */
  @Query(
      "SELECT "
          + "COALESCE(SUM(CASE WHEN r.observedAt < :freshnessCutoff THEN 1L ELSE 0L END), 0L) AS staleCount, "
          + "0L AS badCount, "
          + "0L AS goodCount, "
          + "COALESCE(SUM(CASE WHEN r.observedAt >= :freshnessCutoff AND r.value IS NOT NULL THEN r.value ELSE 0.0 END), 0.0) AS freshSum "
          + "FROM TableObservationsRow r "
          + "WHERE r.scope = :scope AND r.metric = :metric")
  MetricSummary summarizeAggregate(
      @Param("scope") String scope,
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

  /** Cumulative age-bucket projection returned by {@link #summarizeAgeBuckets}. */
  interface AgeBucketSummary {
    long getTotalCount();

    long getStaleCount();

    long getBrokenCount();

    long getLe0Count();

    long getLe1hCount();

    long getLe6hCount();

    long getLe12hCount();

    long getLe24hCount();

    long getLe48hCount();

    long getLe72hCount();

    long getLe7dCount();

    long getLe14dCount();

    double getFreshSum();
  }
}
