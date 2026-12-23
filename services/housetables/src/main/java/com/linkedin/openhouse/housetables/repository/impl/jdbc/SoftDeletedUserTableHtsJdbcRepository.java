package com.linkedin.openhouse.housetables.repository.impl.jdbc;

import com.linkedin.openhouse.housetables.config.db.jdbc.JdbcProviderConfiguration;
import com.linkedin.openhouse.housetables.model.SoftDeletedUserTableRow;
import com.linkedin.openhouse.housetables.model.SoftDeletedUserTableRowPrimaryKey;
import com.linkedin.openhouse.housetables.model.UserTableRow;
import com.linkedin.openhouse.housetables.repository.HtsRepository;
import java.util.List;
import java.util.Optional;
import org.jetbrains.annotations.NotNull;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.transaction.annotation.Transactional;

/**
 * JDBC-backed {@link HtsRepository} for CRUDing {@link UserTableRow}
 *
 * <p>This class gets configured in {@link
 * com.linkedin.openhouse.housetables.config.db.DatabaseConfiguration} with @EnableJpaRepositories.
 * The datasource for the Jpa repository is provided in {@link JdbcProviderConfiguration}.
 */
public interface SoftDeletedUserTableHtsJdbcRepository
    extends HtsRepository<SoftDeletedUserTableRow, SoftDeletedUserTableRowPrimaryKey> {

  /**
   * Find a soft deleted table row uniquely identified by databaseId, tableId, and deletedAt
   * timestamp
   *
   * @param databaseId
   * @param tableId
   * @param deletedAt
   * @return
   */
  @Query(
      "SELECT u FROM SoftDeletedUserTableRow u"
          + " WHERE lower(u.databaseId) = lower(:databaseId)"
          + " AND lower(u.tableId) = lower(:tableId)"
          + " AND u.deletedAtMs = :deletedAt")
  Optional<SoftDeletedUserTableRow> findByDatabaseIdTableIdDeletedAt(
      String databaseId, String tableId, Long deletedAt);

  /**
   * Find all soft deleted tables by any combination of filters. If purgeAfterMs is provided, it
   * will return all soft deleted tables that expire before the given timestamp. Hard-delete copies
   * (purgeAfterMs <= deletedAtMs), which include versions a purge job has claimed, are not
   * returned: a user cannot restore them.
   *
   * @param databaseId
   * @param tableId
   * @param purgeAfterMs
   * @param pageable
   * @return
   */
  @Query(
      "select DISTINCT u from SoftDeletedUserTableRow u where "
          + "(:databaseId IS NULL OR lower(u.databaseId) = lower(:databaseId)) AND "
          + "(:tableId IS NULL OR lower(u.tableId) = lower(:tableId)) AND "
          + "(:purgeAfterMs IS NULL OR u.purgeAfterMs < :purgeAfterMs) AND "
          + "u.purgeAfterMs > u.deletedAtMs")
  Page<SoftDeletedUserTableRow> findAllByFilters(
      String databaseId, String tableId, Long purgeAfterMs, Pageable pageable);

  /**
   * Find soft deleted table rows of all databases whose purgeAfterMs is at or before expiredAsOfMs,
   * after a keyset cursor. The pageable must sort by purgeAfterMs, databaseId, tableId, and
   * deletedAtMs, in that order, so that the cursor is the key of the last row of the previous page.
   * If afterPurgeAfterMs is null, the cursor is not used. No count query runs.
   *
   * @param expiredAsOfMs
   * @param afterPurgeAfterMs
   * @param afterDatabaseId
   * @param afterTableId
   * @param afterDeletedAtMs
   * @param pageable
   * @return
   */
  @Query(
      "select u from SoftDeletedUserTableRow u where u.purgeAfterMs <= :expiredAsOfMs AND "
          + "(:afterPurgeAfterMs IS NULL"
          + " OR u.purgeAfterMs > :afterPurgeAfterMs"
          + " OR (u.purgeAfterMs = :afterPurgeAfterMs AND (u.databaseId > :afterDatabaseId"
          + " OR (u.databaseId = :afterDatabaseId AND (u.tableId > :afterTableId"
          + " OR (u.tableId = :afterTableId AND u.deletedAtMs > :afterDeletedAtMs))))))")
  List<SoftDeletedUserTableRow> findExpiredAfter(
      long expiredAsOfMs,
      Long afterPurgeAfterMs,
      String afterDatabaseId,
      String afterTableId,
      Long afterDeletedAtMs,
      Pageable pageable);

  /**
   * Delete a soft deleted table row uniquely identified by databaseId, tableId, and deletedAt
   * timestamp.
   *
   * @param databaseId
   * @param tableId
   * @param deletedAt
   * @return the number of rows deleted, 0 or 1
   */
  @Query(
      "DELETE FROM SoftDeletedUserTableRow u"
          + " WHERE lower(u.databaseId) = lower(:databaseId)"
          + " AND lower(u.tableId) = lower(:tableId)"
          + " AND u.deletedAtMs = :deletedAt")
  @Modifying
  int deleteByDatabaseIdTableIdDeletedAt(String databaseId, String tableId, Long deletedAt);

  /**
   * Delete one soft deleted table row, identified by databaseId, tableId, and deletedAt, only if a
   * restore can still take it: it has not expired at nowMs, and no purge job has claimed it. A
   * claimed row is a hard-delete copy (purgeAfterMs <= deletedAtMs). The statement locks the row,
   * so it and {@link #claimExpiredForPurge} cannot both succeed.
   *
   * @param databaseId
   * @param tableId
   * @param deletedAt
   * @param nowMs the current time in milliseconds
   * @return the number of rows deleted, 0 or 1
   */
  @Transactional
  @Query(
      "DELETE FROM SoftDeletedUserTableRow u"
          + " WHERE lower(u.databaseId) = lower(:databaseId)"
          + " AND lower(u.tableId) = lower(:tableId)"
          + " AND u.deletedAtMs = :deletedAt"
          + " AND (u.purgeAfterMs IS NULL"
          + " OR (u.purgeAfterMs > u.deletedAtMs AND u.purgeAfterMs > :nowMs))")
  @Modifying
  int deleteRestorableByDatabaseIdTableIdDeletedAt(
      String databaseId, String tableId, Long deletedAt, long nowMs);

  /**
   * Claim one expired soft deleted table row for a purge job: set its purgeAfterMs to its
   * deletedAtMs, which makes it a hard-delete copy. Restore refuses such a row, and the cutoff
   * purge keeps it. A row that is already claimed matches again, so the claim is idempotent.
   *
   * @param databaseId
   * @param tableId
   * @param deletedAt
   * @param nowMs the current time in milliseconds
   * @return the number of rows claimed, 0 or 1
   */
  @Transactional
  @Query(
      "UPDATE SoftDeletedUserTableRow u SET u.purgeAfterMs = u.deletedAtMs"
          + " WHERE lower(u.databaseId) = lower(:databaseId)"
          + " AND lower(u.tableId) = lower(:tableId)"
          + " AND u.deletedAtMs = :deletedAt"
          + " AND u.purgeAfterMs <= :nowMs")
  @Modifying
  int claimExpiredForPurge(String databaseId, String tableId, long deletedAt, long nowMs);

  /**
   * Delete one soft deleted table row, identified by databaseId, tableId, and deletedAt, only if
   * its purgeAfterMs is at or before nowMs.
   *
   * @param databaseId
   * @param tableId
   * @param deletedAt
   * @param nowMs the current time in milliseconds
   * @return the number of rows deleted, 0 or 1
   */
  @Transactional
  @Query(
      "DELETE FROM SoftDeletedUserTableRow u"
          + " WHERE lower(u.databaseId) = lower(:databaseId)"
          + " AND lower(u.tableId) = lower(:tableId)"
          + " AND u.deletedAtMs = :deletedAt"
          + " AND u.purgeAfterMs <= :nowMs")
  @Modifying
  int deleteExpiredByDatabaseIdTableIdDeletedAt(
      String databaseId, String tableId, long deletedAt, long nowMs);

  /**
   * Delete all soft deleted table rows for a given databaseId and tableId that have a purgeAfterMs
   * that is before purgeAfterMs. Hard-delete copies (purgeAfterMs <= deletedAtMs) are kept.
   *
   * @param databaseId
   * @param tableId
   * @param purgeAfterMs
   */
  @Transactional
  @Query(
      "DELETE FROM SoftDeletedUserTableRow u"
          + " WHERE lower(u.databaseId) = lower(:databaseId)"
          + " AND lower(u.tableId) = lower(:tableId)"
          + " AND u.purgeAfterMs < :purgeAfterMs"
          + " AND u.purgeAfterMs > u.deletedAtMs")
  @Modifying
  void deleteByDatabaseIdTableIdPurgeAfterMs(String databaseId, String tableId, Long purgeAfterMs);

  /**
   * Delete all soft deleted table rows for a given databaseId and tableId
   *
   * @param databaseId
   * @param tableId
   */
  @Transactional
  @Query(
      "DELETE FROM SoftDeletedUserTableRow u"
          + " WHERE lower(u.databaseId) = lower(:databaseId)"
          + " AND lower(u.tableId) = lower(:tableId)")
  @Modifying
  void deleteAllByDatabaseIdTableId(String databaseId, String tableId);

  /**
   * Delete all soft deleted table rows for a given databaseId and tableId, except hard-delete
   * copies (purgeAfterMs <= deletedAtMs).
   *
   * @param databaseId
   * @param tableId
   */
  @Transactional
  @Query(
      "DELETE FROM SoftDeletedUserTableRow u"
          + " WHERE lower(u.databaseId) = lower(:databaseId)"
          + " AND lower(u.tableId) = lower(:tableId)"
          + " AND (u.purgeAfterMs IS NULL OR u.purgeAfterMs > u.deletedAtMs)")
  @Modifying
  void deleteAllButHardDeleteCopiesByDatabaseIdTableId(String databaseId, String tableId);

  /**
   * Check if a soft deleted table row exists uniquely identified by databaseId, tableId, and
   * deletedAt timestamp
   *
   * @param databaseId
   * @param tableId
   * @param deletedAt
   * @return
   */
  @Query(
      "SELECT CASE WHEN COUNT(u) > 0 THEN true ELSE false END FROM SoftDeletedUserTableRow u"
          + " WHERE lower(u.databaseId) = lower(:databaseId)"
          + " AND lower(u.tableId) = lower(:tableId)"
          + " AND u.deletedAtMs = :deletedAt")
  boolean existsByDatabaseIdTableIdDeletedAt(String databaseId, String tableId, Long deletedAt);

  /*
   * The following methods are required to maintain the generality of the interface {@link com.linkedin.openhouse.housetables.repository.SoftDeletedHtsRepository}
   */
  @Override
  default @NotNull Optional<SoftDeletedUserTableRow> findById(
      SoftDeletedUserTableRowPrimaryKey userTableRowPrimaryKey) {
    return findByDatabaseIdTableIdDeletedAt(
        userTableRowPrimaryKey.getDatabaseId(),
        userTableRowPrimaryKey.getTableId(),
        userTableRowPrimaryKey.getDeletedAtMs());
  }

  @Override
  default void deleteById(SoftDeletedUserTableRowPrimaryKey softDeletedUserTableRowPrimaryKey) {
    deleteByDatabaseIdTableIdDeletedAt(
        softDeletedUserTableRowPrimaryKey.getDatabaseId(),
        softDeletedUserTableRowPrimaryKey.getTableId(),
        softDeletedUserTableRowPrimaryKey.getDeletedAtMs());
  }

  @Override
  default boolean existsById(SoftDeletedUserTableRowPrimaryKey softDeletedUserTableRowPrimaryKey) {
    return existsByDatabaseIdTableIdDeletedAt(
        softDeletedUserTableRowPrimaryKey.getDatabaseId(),
        softDeletedUserTableRowPrimaryKey.getTableId(),
        softDeletedUserTableRowPrimaryKey.getDeletedAtMs());
  }
}
