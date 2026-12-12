package com.linkedin.openhouse.optimizer.repository;

import com.linkedin.openhouse.optimizer.db.TableObservationId;
import com.linkedin.openhouse.optimizer.db.TableObservationsRow;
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
}
