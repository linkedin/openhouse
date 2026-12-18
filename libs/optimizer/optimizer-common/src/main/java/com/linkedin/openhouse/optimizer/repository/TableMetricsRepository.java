package com.linkedin.openhouse.optimizer.repository;

import com.linkedin.openhouse.optimizer.db.TableMetricsId;
import com.linkedin.openhouse.optimizer.db.TableMetricsRow;
import java.util.List;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.transaction.annotation.Transactional;

/** Spring Data JPA repository for {@code table_metrics} rows in the optimizer DB. */
public interface TableMetricsRepository
    extends JpaRepository<TableMetricsRow, TableMetricsId>, TableMetricsRepositoryCustom {

  /** Return all latest observations for {@code tableUuid}. */
  List<TableMetricsRow> findByTableUuid(String tableUuid);

  /** Return all latest observations for {@code (tableUuid, source)}. */
  List<TableMetricsRow> findByTableUuidAndSource(String tableUuid, String source);

  /**
   * Delete all observations for {@code tableUuid}. Used when a table is dropped so stale rows do
   * not linger in the exporter's denominator.
   */
  @Transactional
  @Modifying(flushAutomatically = true, clearAutomatically = true)
  @Query("DELETE FROM TableMetricsRow r WHERE r.tableUuid = :tableUuid")
  int deleteByTableUuid(@Param("tableUuid") String tableUuid);
}
