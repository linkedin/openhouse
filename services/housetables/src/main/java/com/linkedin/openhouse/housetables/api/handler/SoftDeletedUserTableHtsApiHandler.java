package com.linkedin.openhouse.housetables.api.handler;

import com.linkedin.openhouse.common.api.spec.ApiResponse;
import com.linkedin.openhouse.common.exception.AlreadyExistsException;
import com.linkedin.openhouse.common.exception.RequestValidationFailureException;
import com.linkedin.openhouse.housetables.api.spec.model.SoftDeletedUserTableKey;
import com.linkedin.openhouse.housetables.api.spec.model.UserTable;
import com.linkedin.openhouse.housetables.api.spec.response.EntityResponseBody;
import com.linkedin.openhouse.housetables.api.spec.response.GetAllEntityResponseBody;

/**
 * {@link SoftDeletedUserTableHtsApiHandler} is the API handler for soft deleted user tables. It
 * provides additional methods to restore soft deleted user tables and bulk delete them based on
 * purgeAfterMs.
 */
public interface SoftDeletedUserTableHtsApiHandler
    extends HouseTablesApiHandler<SoftDeletedUserTableKey, UserTable> {

  @Override
  ApiResponse<EntityResponseBody<UserTable>> getEntity(SoftDeletedUserTableKey key);

  @Override
  ApiResponse<Void> deleteEntity(SoftDeletedUserTableKey key)
      throws RequestValidationFailureException;

  @Override
  ApiResponse<EntityResponseBody<UserTable>> putEntity(UserTable entity);

  @Override
  ApiResponse<Void> renameEntity(UserTable fromEntity, UserTable toEntity);

  /**
   * Restores a soft deleted user table from an entity in a Soft Deleted User Tables to User Tables
   *
   * @param softDeletedUserTable table to restore
   * @return
   */
  ApiResponse<EntityResponseBody<UserTable>> restoreEntity(
      SoftDeletedUserTableKey softDeletedUserTable)
      throws AlreadyExistsException, RequestValidationFailureException;

  /**
   * Lists soft deleted user tables of all databases that are expired, in pages. If more results
   * follow, the response has the next page token in a header. Send it as pageToken to get the next
   * page.
   *
   * @param expiredAsOfMs the latest cutoff that the caller accepts
   * @param size the maximum number of results
   * @param pageToken the token of the previous response, or null for the first page
   * @return the results, in {@link GetAllEntityResponseBody#results}
   */
  ApiResponse<GetAllEntityResponseBody<UserTable>> getExpiredEntities(
      long expiredAsOfMs, int size, String pageToken) throws RequestValidationFailureException;

  /**
   * Deletes all soft deleted user tables that match the given tableId and databaseId, and are older
   * than purgeAfterMs
   *
   * @param databaseId
   * @param tableId
   * @param purgeAfterMs
   * @return
   */
  ApiResponse<Void> deleteEntities(String databaseId, String tableId, Long purgeAfterMs)
      throws RequestValidationFailureException;
}
