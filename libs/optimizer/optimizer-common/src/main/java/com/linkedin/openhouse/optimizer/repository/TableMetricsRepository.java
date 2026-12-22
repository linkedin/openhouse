package com.linkedin.openhouse.optimizer.repository;

import com.linkedin.openhouse.optimizer.db.TableMetricsId;
import com.linkedin.openhouse.optimizer.db.TableMetricsRow;
import java.time.Instant;
import java.util.List;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.transaction.annotation.Transactional;

/** Spring Data JPA repository for {@code table_metrics} rows in the optimizer DB. */
public interface TableMetricsRepository
    extends JpaRepository<TableMetricsRow, TableMetricsId>, TableMetricsRepositoryCustom {

  /** Return all latest metrics for {@code tableUuid}. */
  List<TableMetricsRow> findByTableUuid(String tableUuid);

  /** Return all latest metrics for {@code (tableUuid, source)}. */
  List<TableMetricsRow> findByTableUuidAndSource(String tableUuid, String source);

  /**
   * Delete all metrics for {@code tableUuid}. Used when a table is dropped so stale rows do not
   * linger in the exporter's denominator.
   */
  @Transactional
  @Modifying(flushAutomatically = true, clearAutomatically = true)
  @Query("DELETE FROM TableMetricsRow r WHERE r.tableUuid = :tableUuid")
  int deleteByTableUuid(@Param("tableUuid") String tableUuid);

  /**
   * Index-only aggregate over {@code idx_table_metrics_export (source, metric, observed_at, value)}
   * for {@code due_at} epoch-ms metrics.
   *
   * <p>Returns strictly cumulative counts for each window {@code W} in {@code 1h..14d}:
   *
   * <ul>
   *   <li>{@code freshLe*Count}: rows observed within {@code W} ({@code observed_at >= now - W}).
   *   <li>{@code dueLe*Count}: rows confirmed compliant within {@code W} ({@code observed_at >= now
   *       - W AND (value IS NULL OR value >= now - W)}). A table last observed 10 days ago cannot
   *       claim to be within {@code 72h}.
   *   <li>{@code totalCount}: total rows for {@code (source, metric)}.
   *   <li>{@code brokenCount}: rows with {@code value <= 0}.
   * </ul>
   */
  @Query(
      "SELECT "
          + "COUNT(r) AS totalCount, "
          + "COALESCE(SUM(CASE WHEN r.value IS NOT NULL AND r.value <= 0.0 THEN 1L ELSE 0L END), 0L) AS brokenCount, "
          + "COALESCE(SUM(CASE WHEN r.observedAt >= :t1h THEN 1L ELSE 0L END), 0L) AS freshLe1hCount, "
          + "COALESCE(SUM(CASE WHEN r.observedAt >= :t3h THEN 1L ELSE 0L END), 0L) AS freshLe3hCount, "
          + "COALESCE(SUM(CASE WHEN r.observedAt >= :t6h THEN 1L ELSE 0L END), 0L) AS freshLe6hCount, "
          + "COALESCE(SUM(CASE WHEN r.observedAt >= :t12h THEN 1L ELSE 0L END), 0L) AS freshLe12hCount, "
          + "COALESCE(SUM(CASE WHEN r.observedAt >= :t24h THEN 1L ELSE 0L END), 0L) AS freshLe24hCount, "
          + "COALESCE(SUM(CASE WHEN r.observedAt >= :t48h THEN 1L ELSE 0L END), 0L) AS freshLe48hCount, "
          + "COALESCE(SUM(CASE WHEN r.observedAt >= :t72h THEN 1L ELSE 0L END), 0L) AS freshLe72hCount, "
          + "COALESCE(SUM(CASE WHEN r.observedAt >= :t7d THEN 1L ELSE 0L END), 0L) AS freshLe7dCount, "
          + "COALESCE(SUM(CASE WHEN r.observedAt >= :t14d THEN 1L ELSE 0L END), 0L) AS freshLe14dCount, "
          + "COALESCE(SUM(CASE WHEN r.observedAt >= :t1h AND (r.value IS NULL OR r.value >= :ms1h) THEN 1L ELSE 0L END), 0L) AS dueLe1hCount, "
          + "COALESCE(SUM(CASE WHEN r.observedAt >= :t3h AND (r.value IS NULL OR r.value >= :ms3h) THEN 1L ELSE 0L END), 0L) AS dueLe3hCount, "
          + "COALESCE(SUM(CASE WHEN r.observedAt >= :t6h AND (r.value IS NULL OR r.value >= :ms6h) THEN 1L ELSE 0L END), 0L) AS dueLe6hCount, "
          + "COALESCE(SUM(CASE WHEN r.observedAt >= :t12h AND (r.value IS NULL OR r.value >= :ms12h) THEN 1L ELSE 0L END), 0L) AS dueLe12hCount, "
          + "COALESCE(SUM(CASE WHEN r.observedAt >= :t24h AND (r.value IS NULL OR r.value >= :ms24h) THEN 1L ELSE 0L END), 0L) AS dueLe24hCount, "
          + "COALESCE(SUM(CASE WHEN r.observedAt >= :t48h AND (r.value IS NULL OR r.value >= :ms48h) THEN 1L ELSE 0L END), 0L) AS dueLe48hCount, "
          + "COALESCE(SUM(CASE WHEN r.observedAt >= :t72h AND (r.value IS NULL OR r.value >= :ms72h) THEN 1L ELSE 0L END), 0L) AS dueLe72hCount, "
          + "COALESCE(SUM(CASE WHEN r.observedAt >= :t7d AND (r.value IS NULL OR r.value >= :ms7d) THEN 1L ELSE 0L END), 0L) AS dueLe7dCount, "
          + "COALESCE(SUM(CASE WHEN r.observedAt >= :t14d AND (r.value IS NULL OR r.value >= :ms14d) THEN 1L ELSE 0L END), 0L) AS dueLe14dCount "
          + "FROM TableMetricsRow r "
          + "WHERE r.source = :source AND r.metric = :metric")
  AgeBucketSummary summarizeAgeBuckets(
      @Param("source") String source,
      @Param("metric") String metric,
      @Param("t1h") Instant t1h,
      @Param("t3h") Instant t3h,
      @Param("t6h") Instant t6h,
      @Param("t12h") Instant t12h,
      @Param("t24h") Instant t24h,
      @Param("t48h") Instant t48h,
      @Param("t72h") Instant t72h,
      @Param("t7d") Instant t7d,
      @Param("t14d") Instant t14d,
      @Param("ms1h") double ms1h,
      @Param("ms3h") double ms3h,
      @Param("ms6h") double ms6h,
      @Param("ms12h") double ms12h,
      @Param("ms24h") double ms24h,
      @Param("ms48h") double ms48h,
      @Param("ms72h") double ms72h,
      @Param("ms7d") double ms7d,
      @Param("ms14d") double ms14d);

  /**
   * Index-only aggregate over {@code idx_table_metrics_export (source, metric, observed_at, value)}
   * for sum metrics (e.g. {@code due_bytes}).
   */
  @Query(
      "SELECT "
          + "COUNT(r) AS totalCount, "
          + "COALESCE(SUM(COALESCE(r.value, 0.0)), 0.0) AS valueSum "
          + "FROM TableMetricsRow r "
          + "WHERE r.source = :source AND r.metric = :metric")
  SumSummary summarizeSum(@Param("source") String source, @Param("metric") String metric);

  /** Projection returned by {@link #summarizeSum}. */
  interface SumSummary {
    long getTotalCount();

    double getValueSum();
  }

  /** Cumulative age-bucket projection returned by {@link #summarizeAgeBuckets}. */
  interface AgeBucketSummary {
    long getTotalCount();

    long getBrokenCount();

    long getFreshLe1hCount();

    long getFreshLe3hCount();

    long getFreshLe6hCount();

    long getFreshLe12hCount();

    long getFreshLe24hCount();

    long getFreshLe48hCount();

    long getFreshLe72hCount();

    long getFreshLe7dCount();

    long getFreshLe14dCount();

    long getDueLe1hCount();

    long getDueLe3hCount();

    long getDueLe6hCount();

    long getDueLe12hCount();

    long getDueLe24hCount();

    long getDueLe48hCount();

    long getDueLe72hCount();

    long getDueLe7dCount();

    long getDueLe14dCount();
  }
}
