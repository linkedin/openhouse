package com.linkedin.openhouse.optimizer.repository;

import com.linkedin.openhouse.optimizer.db.TableMetricsRow;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import lombok.Value;

/** Custom repository operations for {@code table_metrics}. */
public interface TableMetricsRepositoryCustom {

  /**
   * Atomically upsert all {@code rows} using multi-row {@code INSERT ... ON DUPLICATE KEY UPDATE}
   * statements, overwriting the latest values for existing {@code (metric, source, table_uuid)}
   * keys in a single round trip per batch without a prior {@code SELECT}.
   */
  void upsertAll(List<TableMetricsRow> rows);

  /** Seed missing series at registration without replacing an observation from a worker. */
  void insertIgnoreAll(List<TableMetricsRow> rows);

  /**
   * Aggregate for {@code due_at} epoch-ms metrics across the given cumulative {@code windows},
   * designed to be served by {@code idx_table_metrics_export (source, metric, observed_at, value)}.
   */
  AgeBucketSummary summarizeAgeBuckets(
      String source, String metric, Instant now, List<Duration> windows);

  /** Observed and compliant table counts for one cumulative window {@code W}. */
  @Value
  class BucketCount {
    /** Rows with {@code observed_at >= now - W}. */
    long observed;
    /** Rows with {@code observed_at >= now - W AND (value IS NULL OR value >= now - W)}. */
    long compliant;
  }

  /** Cumulative age-bucket counts returned by {@link #summarizeAgeBuckets}. */
  @Value
  class AgeBucketSummary {
    long totalCount;
    long brokenCount;
    Map<Duration, BucketCount> byWindow;
  }
}
