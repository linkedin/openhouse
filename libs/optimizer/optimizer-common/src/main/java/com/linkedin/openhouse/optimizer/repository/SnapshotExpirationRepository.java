package com.linkedin.openhouse.optimizer.repository;

import com.linkedin.openhouse.optimizer.db.SnapshotExpirationRow;
import java.util.Optional;
import javax.persistence.LockModeType;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.transaction.annotation.Transactional;

/** Spring Data JPA repository for {@code snapshot_expiration} rows in the optimizer DB. */
public interface SnapshotExpirationRepository extends JpaRepository<SnapshotExpirationRow, String> {

  /**
   * The table's row, locked for the rest of the transaction so two concurrent assessments are
   * compared one after the other.
   */
  @Lock(LockModeType.PESSIMISTIC_WRITE)
  @Query("SELECT r FROM SnapshotExpirationRow r WHERE r.tableUuid = :tableUuid")
  Optional<SnapshotExpirationRow> findForUpdate(@Param("tableUuid") String tableUuid);

  /** Delete the table's row, if present. Returns the number of rows removed (0 or 1). */
  @Transactional
  @Modifying(flushAutomatically = true, clearAutomatically = true)
  @Query("DELETE FROM SnapshotExpirationRow r WHERE r.tableUuid = :tableUuid")
  int deleteByTableUuid(@Param("tableUuid") String tableUuid);
}
