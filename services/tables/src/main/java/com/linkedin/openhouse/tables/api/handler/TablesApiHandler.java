package com.linkedin.openhouse.tables.api.handler;

import com.linkedin.openhouse.common.api.spec.ApiResponse;
import com.linkedin.openhouse.common.exception.AlreadyExistsException;
import com.linkedin.openhouse.common.exception.ClientCapabilityMissingException;
import com.linkedin.openhouse.common.exception.EntityConcurrentModificationException;
import com.linkedin.openhouse.common.exception.HistoricPartitionColumnRemovedException;
import com.linkedin.openhouse.common.exception.InvalidSchemaEvolutionException;
import com.linkedin.openhouse.common.exception.LockConflictException;
import com.linkedin.openhouse.common.exception.NoSuchUserTableException;
import com.linkedin.openhouse.common.exception.OpenHouseCommitStateUnknownException;
import com.linkedin.openhouse.common.exception.RequestValidationFailureException;
import com.linkedin.openhouse.common.exception.SystemOnlyLockAccessDeniedException;
import com.linkedin.openhouse.common.exception.TableCountLimitExceededException;
import com.linkedin.openhouse.common.exception.UnsupportedClientOperationException;
import com.linkedin.openhouse.tables.api.spec.v0.request.CreateUpdateLockRequestBody;
import com.linkedin.openhouse.tables.api.spec.v0.request.CreateUpdateTableRequestBody;
import com.linkedin.openhouse.tables.api.spec.v0.request.UpdateAclPoliciesRequestBody;
import com.linkedin.openhouse.tables.api.spec.v0.request.components.LockReason;
import com.linkedin.openhouse.tables.api.spec.v0.response.GetAclPoliciesResponseBody;
import com.linkedin.openhouse.tables.api.spec.v0.response.GetAllSoftDeletedTablesResponseBody;
import com.linkedin.openhouse.tables.api.spec.v0.response.GetAllTablesResponseBody;
import com.linkedin.openhouse.tables.api.spec.v0.response.GetTableResponseBody;
import java.util.List;

/**
 * Interface layer between REST and Tables backend. The implementation is injected into the Service
 * Controller.
 */
public interface TablesApiHandler {

  /**
   * Function to Get Table Resource for given databaseId and tableId
   *
   * @param databaseId
   * @param tableId
   * @param actingPrincipal
   * @return the table response body that would be returned to the client.
   */
  ApiResponse<GetTableResponseBody> getTable(
      String databaseId, String tableId, String actingPrincipal)
      throws ClientCapabilityMissingException, NoSuchUserTableException,
          RequestValidationFailureException, SystemOnlyLockAccessDeniedException;

  /**
   * Function to check whether a table exists for the given databaseId and tableId.
   *
   * @param databaseId
   * @param tableId
   * @return an empty-bodied response with HTTP 200 if the table exists, HTTP 404 otherwise.
   */
  ApiResponse<Void> tableExists(String databaseId, String tableId)
      throws RequestValidationFailureException;

  /**
   * Function to Get all Table Resources in a given databaseId by filters and return requested
   * columns. If no columns are specified only identifier columns are returned.
   *
   * @param databaseId
   * @return Response containing a list of tables to be returned to the client.
   */
  ApiResponse<GetAllTablesResponseBody> searchTables(String databaseId)
      throws NoSuchUserTableException, RequestValidationFailureException;

  /**
   * Function to Get one Page of Table Resources in a given databaseId given the page size and sort
   * the results by the sortBy field. The caller may optionally request that additional fields
   * (beyond databaseId + tableId) be populated on each returned table. When {@code fields} is
   * non-empty, {@code actingPrincipal} must hold GET_TABLE_METADATA on the database.
   *
   * @param databaseId
   * @param page
   * @param size
   * @param sortBy
   * @param fields optional list of GetTableResponseBody field names to populate
   * @param actingPrincipal authenticated user; required when {@code fields} is non-empty
   * @return A page of tables in the given database.
   */
  ApiResponse<GetAllTablesResponseBody> searchTables(
      String databaseId,
      int page,
      int size,
      String sortBy,
      List<String> fields,
      String actingPrincipal)
      throws RequestValidationFailureException;

  /**
   * Function to Create Table Resource in a given databaseId
   *
   * @param databaseId
   * @param createUpdateTableRequestBody
   * @return the table response body that would be returned to the client.
   */
  ApiResponse<GetTableResponseBody> createTable(
      String databaseId,
      CreateUpdateTableRequestBody createUpdateTableRequestBody,
      String tableCreator)
      throws AlreadyExistsException, ClientCapabilityMissingException,
          EntityConcurrentModificationException, HistoricPartitionColumnRemovedException,
          InvalidSchemaEvolutionException, NoSuchUserTableException,
          OpenHouseCommitStateUnknownException, RequestValidationFailureException,
          TableCountLimitExceededException, UnsupportedClientOperationException;

  /**
   * Function to Create/Update Table Resource in a given databaseId
   *
   * @param databaseId
   * @param tableId
   * @param createUpdateTableRequestBody
   * @return the table response body that would be returned to the client.
   */
  ApiResponse<GetTableResponseBody> updateTable(
      String databaseId,
      String tableId,
      CreateUpdateTableRequestBody createUpdateTableRequestBody,
      String tableCreatorUpdator)
      throws AlreadyExistsException, ClientCapabilityMissingException,
          EntityConcurrentModificationException, HistoricPartitionColumnRemovedException,
          InvalidSchemaEvolutionException, NoSuchUserTableException,
          OpenHouseCommitStateUnknownException, RequestValidationFailureException,
          TableCountLimitExceededException, UnsupportedClientOperationException;

  /**
   * Function to Delete a Table Resource identified by tableId in a given databaseId
   *
   * @param databaseId
   * @param tableId
   * @param actingPrincipal
   * @return empty body on successful delete
   */
  ApiResponse<Void> deleteTable(String databaseId, String tableId, String actingPrincipal)
      throws NoSuchUserTableException, RequestValidationFailureException;

  /**
   * Function to Rename a Table Resource identified by fromTableId in a given fromDatabaseId to
   * toTableId in a given toDatabaseId
   *
   * @param fromDatabaseId
   * @param fromTableId
   * @param toDatabaseId
   * @param toTableId
   * @param actingPrincipal
   * @return empty body on successful delete
   */
  ApiResponse<Void> renameTable(
      String fromDatabaseId,
      String fromTableId,
      String toDatabaseId,
      String toTableId,
      String actingPrincipal)
      throws AlreadyExistsException, NoSuchUserTableException, RequestValidationFailureException,
          UnsupportedClientOperationException;
  /**
   * Function to update aclPolicy on a Table Resource identified by tableId in a given databaseId.
   *
   * @param databaseId
   * @param tableId
   * @param updateAclPoliciesRequestBody
   * @param actingPrincipal
   * @return empty body on successful update
   */
  ApiResponse<Void> updateAclPolicies(
      String databaseId,
      String tableId,
      UpdateAclPoliciesRequestBody updateAclPoliciesRequestBody,
      String actingPrincipal)
      throws NoSuchUserTableException, RequestValidationFailureException,
          UnsupportedClientOperationException;

  /**
   * Function to list aclPolicies on a Table Resource identified by tableId in a given databaseId.
   *
   * @param databaseId
   * @param tableId
   * @param actingPrincipal
   * @return the acl policies defined on the table that would be returned to the client
   */
  ApiResponse<GetAclPoliciesResponseBody> getAclPolicies(
      String databaseId, String tableId, String actingPrincipal)
      throws NoSuchUserTableException, RequestValidationFailureException;

  /**
   * Function to list aclPolicies for a principal on a Table Resource identified by tableId in a
   * given databaseId.
   *
   * @param databaseId
   * @param tableId
   * @param actingPrincipal
   * @param userPrincipal
   * @return the acl policies defined for the userPrincipal on the table that would be returned to
   *     the client
   */
  ApiResponse<GetAclPoliciesResponseBody> getAclPoliciesForUserPrincipal(
      String databaseId, String tableId, String actingPrincipal, String userPrincipal)
      throws NoSuchUserTableException, RequestValidationFailureException;

  /**
   * @param databaseId
   * @param tableId
   * @param createUpdateLockRequestBody
   * @param tableCreatorUpdator
   * @return empty body on successful update
   */
  ApiResponse<Void> createLock(
      String databaseId,
      String tableId,
      CreateUpdateLockRequestBody createUpdateLockRequestBody,
      String tableCreatorUpdator)
      throws AlreadyExistsException, EntityConcurrentModificationException,
          HistoricPartitionColumnRemovedException, InvalidSchemaEvolutionException,
          LockConflictException, NoSuchUserTableException, OpenHouseCommitStateUnknownException,
          RequestValidationFailureException, TableCountLimitExceededException,
          UnsupportedClientOperationException;

  /**
   * Function to Delete a Table lock Resource identified by tableId in a given databaseId
   *
   * @param databaseId
   * @param tableId
   * @param tableCreatorUpdator
   * @return empty body on successful delete
   */
  ApiResponse<Void> deleteLock(String databaseId, String tableId, String tableCreatorUpdator)
      throws AlreadyExistsException, EntityConcurrentModificationException,
          HistoricPartitionColumnRemovedException, InvalidSchemaEvolutionException,
          LockConflictException, NoSuchUserTableException, OpenHouseCommitStateUnknownException,
          RequestValidationFailureException, TableCountLimitExceededException,
          UnsupportedClientOperationException;

  /**
   * Remove a table lock only when its reason matches, using existing lock authorization.
   *
   * @param databaseId
   * @param tableId
   * @param reason expected lock reason
   * @param tableCreatorUpdator authenticated caller requiring LOCK_ADMIN permission
   * @return empty body when the matching lock is removed or already inactive
   */
  ApiResponse<Void> deleteLock(
      String databaseId, String tableId, LockReason reason, String tableCreatorUpdator)
      throws AlreadyExistsException, EntityConcurrentModificationException,
          HistoricPartitionColumnRemovedException, InvalidSchemaEvolutionException,
          LockConflictException, NoSuchUserTableException, OpenHouseCommitStateUnknownException,
          RequestValidationFailureException, TableCountLimitExceededException,
          UnsupportedClientOperationException;

  /**
   * Function to perform a paginated search on soft deleted tables in a given database ID, with
   * optional filtering by table ID
   *
   * @param databaseId The database ID to search in
   * @param tableId The table ID to filter by (optional)
   * @param page The page number
   * @param size The number of results per page
   * @param sortBy The field to sort by (optional)
   * @param actingPrincipal The principal performing the action
   * @return Response containing a page of soft deleted tables
   */
  ApiResponse<GetAllSoftDeletedTablesResponseBody> searchSoftDeletedTables(
      String databaseId, String tableId, int page, int size, String sortBy, String actingPrincipal)
      throws NoSuchUserTableException, RequestValidationFailureException;

  /**
   * Function to permanently delete a soft deleted table that has passed its purge time
   *
   * @param databaseId The database ID
   * @param tableId The table ID
   * @param purgeAfterMs The timestamp after which tables should be purged (in milliseconds)
   * @param actingPrincipal The principal performing the action
   * @return Empty response on successful purge
   */
  ApiResponse<Void> purgeSoftDeletedTable(
      String databaseId, String tableId, long purgeAfterMs, String actingPrincipal)
      throws NoSuchUserTableException, RequestValidationFailureException;

  /**
   * Function to restore a soft deleted table
   *
   * @param databaseId The database ID
   * @param tableId The table ID
   * @param deletedAtMs The timestamp when the table was deleted
   * @param actingPrincipal The principal performing the action
   * @return Empty response on successful restore
   */
  ApiResponse<Void> restoreTable(
      String databaseId, String tableId, long deletedAtMs, String actingPrincipal)
      throws AlreadyExistsException, NoSuchUserTableException, RequestValidationFailureException,
          TableCountLimitExceededException;
}
