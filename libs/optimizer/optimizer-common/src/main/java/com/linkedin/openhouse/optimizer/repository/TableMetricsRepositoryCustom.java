package com.linkedin.openhouse.optimizer.repository;

import com.linkedin.openhouse.optimizer.db.TableMetricsRow;
import java.util.List;

/** Custom repository operations for {@code table_metrics}. */
public interface TableMetricsRepositoryCustom {

  /**
   * Atomically upsert all {@code rows} using multi-row {@code INSERT ... ON DUPLICATE KEY UPDATE}
   * statements, overwriting the latest values for existing {@code (metric, source, table_uuid)}
   * keys in a single round trip per batch without a prior {@code SELECT}.
   */
  void upsertAll(List<TableMetricsRow> rows);
}
