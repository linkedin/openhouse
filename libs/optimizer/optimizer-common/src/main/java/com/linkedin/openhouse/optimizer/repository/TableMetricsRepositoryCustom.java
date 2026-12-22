package com.linkedin.openhouse.optimizer.repository;

import com.linkedin.openhouse.optimizer.db.TableMetricsRow;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import lombok.Value;

/** Custom repository operations for {@code table_metrics}. */
public interface TableMetricsRepositoryCustom {

  /**
   * Atomically upsert all {@code rows} using multi-row {@code INSERT ... ON DUPLICATE KEY UPDATE}
   * statements, overwriting the latest values for existing {@code (metric, source, table_uuid)}
   * keys in a single round trip per batch without a prior {@code SELECT}.
   */
  void upsertAll(List<TableMetricsRow> rows);

  /**
   * Index-only aggregate over {@code idx_table_metrics_export (source, metric, observed_at, value)}
   * for {@code due_at} epoch-ms metrics across the given cumulative {@code windows}.
   *
   * <p>For each window {@code W = windows.get(i)}:
   *
   * <ul>
   *   <li>{@code observedCounts[i]}: rows with {@code observed_at >= now - W}.
   *   <li>{@code compliantCounts[i]}: rows with {@code observed_at >= now - W AND (value IS NULL OR
   *       value >= now - W)}.
   * </ul>
   */
  AgeBucketSummary summarizeAgeBuckets(
      String source, String metric, Instant now, List<Duration> windows);

  /** Cumulative age-bucket counts returned by {@link #summarizeAgeBuckets}. */
  @Value
  class AgeBucketSummary {
    long totalCount;
    long brokenCount;
    long[] observedCounts;
    long[] compliantCounts;
  }
}
