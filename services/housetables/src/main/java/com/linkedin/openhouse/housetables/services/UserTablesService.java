package com.linkedin.openhouse.housetables.services;

import com.linkedin.openhouse.housetables.api.spec.model.UserTable;
import com.linkedin.openhouse.housetables.dto.model.UserTableDto;
import com.linkedin.openhouse.housetables.services.model.ExpiredTableCursor;
import com.linkedin.openhouse.housetables.services.model.ExpiredTablesPage;
import com.linkedin.openhouse.housetables.services.model.PurgeClaimResult;
import com.linkedin.openhouse.housetables.services.model.PurgeResult;
import com.linkedin.openhouse.housetables.services.model.UserViewQuery;
import java.util.List;
import java.util.Optional;
import org.springframework.data.domain.Page;
import org.springframework.data.util.Pair;

/**
 * Service Interface for Implementing /hts/tables endpoint.
 *
 * <p>The neutral and view methods report absence as an empty {@link Optional} and nothing else: a
 * repository or hydration failure surfaces as {@link CorruptUserTableDataException} or {@link
 * UserTableReadException}, because reporting an unreadable row as absent is how an occupant gets
 * overwritten.
 */
public interface UserTablesService {
  /**
   * @param databaseId part of the primary composite key
   * @param tableId part of the primary composite key
   * @return {@link UserTableDto}. Avoid using {@link UserTable} directly for decoupling between
   *     service and transport layer.
   */
  UserTableDto getUserTable(String databaseId, String tableId);

  /** Reads the occupant of a key whatever its type, for collision detection. */
  Optional<UserTableDto> getNeutralEntity(String databaseId, String tableId);

  /** A table or a legacy null at the key resolves as absent. */
  Optional<UserTableDto> getUserView(String databaseId, String tableId);

  /**
   * Given a partially filled {@link UserTable} object, prepare list of {@link UserTableDto}s that
   * matches with the provided {@link UserTable}. See
   * com.linkedin.openhouse.housetables.dto.model.UserTableDto#match for the definition of match.
   *
   * @param userTable object served as filtering condition.
   * @return list of {@link UserTableDto}s that matches the provided {@link UserTable}
   */
  List<UserTableDto> getAllUserTables(UserTable userTable);

  /**
   * Given a partially filled {@link UserTable} object, prepare a paginated {@link UserTableDto}s
   * that matches with the provided {@link UserTable}. See
   * com.linkedin.openhouse.housetables.dto.model.UserTableDto#match for the definition of match.
   *
   * @param userTable
   * @param page The page number to be retrieved
   * @param size The number of {@link UserTableDto}s in the specified page
   * @param sortBy The results sorted by field in {@link UserTable}. For example, tableId,
   *     databaseId
   * @return
   */
  Page<UserTableDto> getAllUserTables(UserTable userTable, int page, int size, String sortBy);

  Page<UserTableDto> getAllUserViews(UserViewQuery query, int page, int size, String sortBy);

  /**
   * Given a databaseId and tableId, delete the user table entry from the House Table.
   *
   * @return the deletedAtMs of the soft-deleted copy, or empty if no copy was kept
   */
  Optional<Long> deleteUserTable(String databaseId, String tableId, boolean isSoftDelete);

  /**
   * Views cannot be soft-deleted by design.
   *
   * @return false when no view held the key, covering absence and a wrong-type occupant alike
   */
  boolean deleteUserView(String databaseId, String tableId);

  /**
   * Create or update a {@link UserTable} row in House table.
   *
   * @param userTable The object attempted to be used for update/creation.
   * @return A pair of object: The first {@link UserTableDto} is the actual saved object. The second
   *     boolean is set to true if overwritten occurred. This is to differentiate between creation
   *     and update of {@link UserTableDto}.
   */
  Pair<UserTableDto, Boolean> putUserTable(UserTable userTable);

  /**
   * Create or update a view row in House table. The method, not the payload, is the authority on
   * the type: a transport {@code entityType} is overwritten with VIEW before the row is saved.
   *
   * @return the saved DTO, and true when an existing view was overwritten rather than created
   */
  Pair<UserTableDto, Boolean> putUserView(UserTable userView);

  /**
   * Rename a {@link UserTable} row in House table.
   *
   * @param fromDatabaseId The databaseId of the row to rename.
   * @param fromTableId The tableId of the row to rename.
   * @param toDatabaseId The new databaseId of the renamed row.
   * @param toTableId The new tableId of the renamed row.
   * @param metadataLocation The new metadata file of the table with updated table properties for
   *     updated ids.
   */
  void renameUserTable(
      String fromDatabaseId,
      String fromTableId,
      String toDatabaseId,
      String toTableId,
      String metadataLocation);

  /**
   * Restore a soft-deleted user table identified by its databaseId, tableId, and deletedAtMs
   *
   * @param databaseId
   * @param tableId
   * @param deletedAtMs
   */
  UserTableDto restoreUserTable(String databaseId, String tableId, Long deletedAtMs);

  /**
   * Delete soft deleted user tables given a databaseId, tableId that are older than the given
   * purgeAfterMs
   *
   * @param databaseId
   * @param tableId
   * @param purgeAfterMs
   */
  void purgeSoftDeletedUserTables(String databaseId, String tableId, Long purgeAfterMs);

  /**
   * Permanently delete one expired soft deleted version of a user table. A version that has not
   * expired is not deleted, because it can still be restored.
   *
   * @param databaseId
   * @param tableId
   * @param deletedAtMs the deletedAtMs that identifies the version
   * @return {@link PurgeResult#DELETED} if the version was deleted, {@link PurgeResult#NOT_FOUND}
   *     if it does not exist, or {@link PurgeResult#NOT_EXPIRED} if it has not expired
   */
  PurgeResult purgeSoftDeletedUserTable(String databaseId, String tableId, long deletedAtMs);

  /**
   * Claim one expired soft deleted version of a user table for a purge job. The claim makes the
   * version a hard-delete copy (purgeAfterMs = deletedAtMs), so no restore can take it, on any
   * host, whatever its clock. A purge job must claim a version before it deletes its files.
   *
   * @param databaseId
   * @param tableId
   * @param deletedAtMs the deletedAtMs that identifies the version
   * @return {@link PurgeClaimResult#CLAIMED} if the version is claimed, {@link
   *     PurgeClaimResult#NOT_FOUND} if it does not exist, or {@link PurgeClaimResult#NOT_EXPIRED}
   *     if it has not expired
   */
  PurgeClaimResult claimSoftDeletedUserTableForPurge(
      String databaseId, String tableId, long deletedAtMs);

  /**
   * List soft deleted versions of all databases that are expired, in pages. The order is
   * purgeAfterMs, databaseId, tableId, and deletedAtMs.
   *
   * <p>HTS sets the cutoff of the scan on the first page: the earlier of expiredAsOfMs and the HTS
   * clock minus a safety margin. Each page uses the cutoff from the cursor, so the scan stays
   * fixed. A purge job must claim each returned version with {@link
   * #claimSoftDeletedUserTableForPurge} before it deletes its files: a restore that read the
   * version before it expired can still take it until the claim.
   *
   * @param expiredAsOfMs the latest cutoff that the caller accepts
   * @param size the maximum number of results
   * @param cursor the cursor of the previous page, or empty for the first page
   * @return the results, and the cursor of the next page if more versions follow
   */
  ExpiredTablesPage getExpiredSoftDeletedTables(
      long expiredAsOfMs, int size, Optional<ExpiredTableCursor> cursor);

  /**
   * Get all soft deleted tables by filters.
   *
   * <p>Currently the filters supported are limited to databaseId, tableId, and purgeAfterMs.
   * Hard-delete copies, which include versions a purge job has claimed, are not returned: a user
   * cannot restore them. A purge job finds them with {@link #getExpiredSoftDeletedTables}.
   *
   * @param userTable
   * @param page
   * @param size
   * @param sortBy
   * @return
   */
  Page<UserTableDto> getAllSoftDeletedTables(
      UserTable userTable, int page, int size, String sortBy);
}
