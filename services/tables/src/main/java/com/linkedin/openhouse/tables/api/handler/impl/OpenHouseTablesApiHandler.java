package com.linkedin.openhouse.tables.api.handler.impl;

import com.linkedin.openhouse.cluster.configs.ClusterProperties;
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
import com.linkedin.openhouse.tables.api.handler.TablesApiHandler;
import com.linkedin.openhouse.tables.api.spec.v0.request.CreateUpdateLockRequestBody;
import com.linkedin.openhouse.tables.api.spec.v0.request.CreateUpdateTableRequestBody;
import com.linkedin.openhouse.tables.api.spec.v0.request.UpdateAclPoliciesRequestBody;
import com.linkedin.openhouse.tables.api.spec.v0.request.components.LockReason;
import com.linkedin.openhouse.tables.api.spec.v0.response.GetAclPoliciesResponseBody;
import com.linkedin.openhouse.tables.api.spec.v0.response.GetAllSoftDeletedTablesResponseBody;
import com.linkedin.openhouse.tables.api.spec.v0.response.GetAllTablesResponseBody;
import com.linkedin.openhouse.tables.api.spec.v0.response.GetTableResponseBody;
import com.linkedin.openhouse.tables.api.validator.TablesApiValidator;
import com.linkedin.openhouse.tables.dto.mapper.TablesMapper;
import com.linkedin.openhouse.tables.model.TableDto;
import com.linkedin.openhouse.tables.readbridge.ReadBridgeConfigResolver;
import com.linkedin.openhouse.tables.services.TablesService;
import java.util.List;
import java.util.stream.Collectors;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.util.Pair;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;

/**
 * Default OpenHouse Tables API Handler Implementation that is the layer between REST and Backend.
 */
@Component
public class OpenHouseTablesApiHandler implements TablesApiHandler {

  @Autowired private TablesApiValidator tablesApiValidator;

  @Autowired private TablesService tableService;

  @Autowired private TablesMapper tablesMapper;

  @Autowired private ClusterProperties clusterProperties;

  @Autowired private ReadBridgeConfigResolver readBridgeConfigResolver;

  /**
   * Adds {@code config}, the per-table client settings such as column defaults, to a table
   * response. GET only: clients read it when they load a table, so create and update responses omit
   * it.
   */
  private GetTableResponseBody withConfig(GetTableResponseBody body, TableDto tableDto) {
    return body.toBuilder().config(readBridgeConfigResolver.resolve(tableDto)).build();
  }

  @Override
  public ApiResponse<GetTableResponseBody> getTable(
      String databaseId, String tableId, String actingPrincipal)
      throws ClientCapabilityMissingException, NoSuchUserTableException,
          RequestValidationFailureException, SystemOnlyLockAccessDeniedException {
    tablesApiValidator.validateGetTable(databaseId, tableId);
    TableDto tableDto = tableService.getTable(databaseId, tableId, actingPrincipal);
    return ApiResponse.<GetTableResponseBody>builder()
        .httpStatus(HttpStatus.OK)
        .responseBody(withConfig(tablesMapper.toGetTableResponseBody(tableDto), tableDto))
        .build();
  }

  @Override
  public ApiResponse<Void> tableExists(String databaseId, String tableId)
      throws RequestValidationFailureException {
    tablesApiValidator.validateGetTable(databaseId, tableId);
    return ApiResponse.<Void>builder()
        .httpStatus(
            tableService.tableExists(databaseId, tableId) ? HttpStatus.OK : HttpStatus.NOT_FOUND)
        .build();
  }

  @Override
  public ApiResponse<GetAllTablesResponseBody> searchTables(String databaseId)
      throws RequestValidationFailureException {
    tablesApiValidator.validateSearchTables(databaseId);
    return ApiResponse.<GetAllTablesResponseBody>builder()
        .httpStatus(HttpStatus.OK)
        .responseBody(
            GetAllTablesResponseBody.builder()
                .results(
                    tableService.searchTables(databaseId).stream()
                        .map(tableDto -> tablesMapper.toGetTableResponseBody(tableDto))
                        .collect(Collectors.toList()))
                .build())
        .build();
  }

  @Override
  public ApiResponse<GetAllTablesResponseBody> searchTables(
      String databaseId,
      int page,
      int size,
      String sortBy,
      List<String> fields,
      String actingPrincipal)
      throws RequestValidationFailureException {
    tablesApiValidator.validateSearchTables(databaseId, page, size, sortBy, fields);
    return ApiResponse.<GetAllTablesResponseBody>builder()
        .httpStatus(HttpStatus.OK)
        .responseBody(
            GetAllTablesResponseBody.builder()
                .pageResults(
                    tableService
                        .searchTables(databaseId, page, size, sortBy, fields, actingPrincipal)
                        .map(tableDto -> tablesMapper.toGetTableResponseBody(tableDto)))
                .build())
        .build();
  }

  @Override
  public ApiResponse<GetTableResponseBody> createTable(
      String databaseId,
      CreateUpdateTableRequestBody createUpdateTableRequestBody,
      String tableCreator)
      throws AlreadyExistsException, ClientCapabilityMissingException,
          EntityConcurrentModificationException, HistoricPartitionColumnRemovedException,
          InvalidSchemaEvolutionException, OpenHouseCommitStateUnknownException,
          RequestValidationFailureException, TableCountLimitExceededException,
          UnsupportedClientOperationException {
    tablesApiValidator.validateCreateTable(
        clusterProperties.getClusterName(), databaseId, createUpdateTableRequestBody);
    Pair<TableDto, Boolean> putResult =
        tableService.putTable(createUpdateTableRequestBody, tableCreator, true);
    TableDto tableDto = putResult.getFirst();
    return ApiResponse.<GetTableResponseBody>builder()
        .httpStatus(HttpStatus.CREATED)
        .responseBody(tablesMapper.toGetTableResponseBody(tableDto))
        .build();
  }

  @Override
  public ApiResponse<GetTableResponseBody> updateTable(
      String databaseId,
      String tableId,
      CreateUpdateTableRequestBody createUpdateTableRequestBody,
      String tableCreatorUpdator)
      throws AlreadyExistsException, ClientCapabilityMissingException,
          EntityConcurrentModificationException, HistoricPartitionColumnRemovedException,
          InvalidSchemaEvolutionException, OpenHouseCommitStateUnknownException,
          RequestValidationFailureException, TableCountLimitExceededException,
          UnsupportedClientOperationException {
    tablesApiValidator.validateUpdateTable(
        clusterProperties.getClusterName(), databaseId, tableId, createUpdateTableRequestBody);
    Pair<TableDto, Boolean> putResult =
        tableService.putTable(createUpdateTableRequestBody, tableCreatorUpdator, false);
    HttpStatus status = putResult.getSecond() ? HttpStatus.CREATED : HttpStatus.OK;
    TableDto tableDto = putResult.getFirst();
    return ApiResponse.<GetTableResponseBody>builder()
        .httpStatus(status)
        .responseBody(tablesMapper.toGetTableResponseBody(tableDto))
        .build();
  }

  @Override
  public ApiResponse<Void> deleteTable(String databaseId, String tableId, String actingPrincipal)
      throws NoSuchUserTableException, RequestValidationFailureException {
    tablesApiValidator.validateDeleteTable(databaseId, tableId);
    tableService.deleteTable(databaseId, tableId, actingPrincipal);
    return ApiResponse.<Void>builder().httpStatus(HttpStatus.NO_CONTENT).build();
  }

  @Override
  public ApiResponse<Void> renameTable(
      String fromDatabaseId,
      String fromTableId,
      String toDatabaseId,
      String toTableId,
      String actingPrincipal)
      throws AlreadyExistsException, NoSuchUserTableException, RequestValidationFailureException,
          UnsupportedClientOperationException {
    tablesApiValidator.validateRenameTable(fromDatabaseId, fromTableId, toDatabaseId, toTableId);
    tableService.renameTable(fromDatabaseId, fromTableId, toDatabaseId, toTableId, actingPrincipal);
    return ApiResponse.<Void>builder().httpStatus(HttpStatus.NO_CONTENT).build();
  }

  @Override
  public ApiResponse<Void> updateAclPolicies(
      String databaseId,
      String tableId,
      UpdateAclPoliciesRequestBody updateAclPoliciesRequestBody,
      String actingPrincipal)
      throws NoSuchUserTableException, RequestValidationFailureException,
          UnsupportedClientOperationException {
    tablesApiValidator.validateUpdateAclPolicies(databaseId, tableId, updateAclPoliciesRequestBody);
    tableService.updateAclPolicies(
        databaseId, tableId, updateAclPoliciesRequestBody, actingPrincipal);
    return ApiResponse.<Void>builder().httpStatus(HttpStatus.NO_CONTENT).build();
  }

  @Override
  public ApiResponse<GetAclPoliciesResponseBody> getAclPolicies(
      String databaseId, String tableId, String actingPrincipal)
      throws NoSuchUserTableException, RequestValidationFailureException {
    tablesApiValidator.validateGetAclPolicies(databaseId, tableId);
    return ApiResponse.<GetAclPoliciesResponseBody>builder()
        .httpStatus(HttpStatus.OK)
        .responseBody(
            GetAclPoliciesResponseBody.builder()
                .results(
                    tableService.getAclPolicies(databaseId, tableId, actingPrincipal).stream()
                        .collect(Collectors.toList()))
                .build())
        .build();
  }

  @Override
  public ApiResponse<GetAclPoliciesResponseBody> getAclPoliciesForUserPrincipal(
      String databaseId, String tableId, String actingPrincipal, String userPrincipal)
      throws NoSuchUserTableException, RequestValidationFailureException {
    tablesApiValidator.validateGetAclPolicies(databaseId, tableId);
    return ApiResponse.<GetAclPoliciesResponseBody>builder()
        .httpStatus(HttpStatus.OK)
        .responseBody(
            GetAclPoliciesResponseBody.builder()
                .results(
                    tableService.getAclPolicies(databaseId, tableId, actingPrincipal, userPrincipal)
                        .stream()
                        .collect(Collectors.toList()))
                .build())
        .build();
  }

  @Override
  public ApiResponse<Void> createLock(
      String databaseId,
      String tableId,
      CreateUpdateLockRequestBody createUpdateLockRequestBody,
      String tableCreatorUpdator)
      throws AlreadyExistsException, EntityConcurrentModificationException,
          HistoricPartitionColumnRemovedException, InvalidSchemaEvolutionException,
          LockConflictException, NoSuchUserTableException, OpenHouseCommitStateUnknownException,
          RequestValidationFailureException, TableCountLimitExceededException,
          UnsupportedClientOperationException {
    tablesApiValidator.validateCreateLock(databaseId, tableId, createUpdateLockRequestBody);
    tableService.createLock(databaseId, tableId, createUpdateLockRequestBody, tableCreatorUpdator);
    return ApiResponse.<Void>builder().httpStatus(HttpStatus.CREATED).build();
  }

  @Override
  public ApiResponse<Void> deleteLock(String databaseId, String tableId, String tableCreatorUpdator)
      throws AlreadyExistsException, EntityConcurrentModificationException,
          HistoricPartitionColumnRemovedException, InvalidSchemaEvolutionException,
          LockConflictException, NoSuchUserTableException, OpenHouseCommitStateUnknownException,
          RequestValidationFailureException, TableCountLimitExceededException,
          UnsupportedClientOperationException {
    tablesApiValidator.validateGetTable(databaseId, tableId);
    tableService.deleteLock(databaseId, tableId, tableCreatorUpdator);
    return ApiResponse.<Void>builder().httpStatus(HttpStatus.NO_CONTENT).build();
  }

  @Override
  public ApiResponse<Void> deleteLock(
      String databaseId, String tableId, LockReason reason, String tableCreatorUpdator)
      throws AlreadyExistsException, EntityConcurrentModificationException,
          HistoricPartitionColumnRemovedException, InvalidSchemaEvolutionException,
          LockConflictException, NoSuchUserTableException, OpenHouseCommitStateUnknownException,
          RequestValidationFailureException, TableCountLimitExceededException,
          UnsupportedClientOperationException {
    tablesApiValidator.validateGetTable(databaseId, tableId);
    tableService.deleteLock(databaseId, tableId, reason, tableCreatorUpdator);
    return ApiResponse.<Void>builder().httpStatus(HttpStatus.NO_CONTENT).build();
  }

  @Override
  public ApiResponse<GetAllSoftDeletedTablesResponseBody> searchSoftDeletedTables(
      String databaseId, String tableId, int page, int size, String sortBy, String actingPrincipal)
      throws RequestValidationFailureException {
    tablesApiValidator.validateSearchSoftDeletedTables(databaseId, tableId, page, size, sortBy);
    return ApiResponse.<GetAllSoftDeletedTablesResponseBody>builder()
        .httpStatus(HttpStatus.OK)
        .responseBody(
            tablesMapper.toGetAllSoftDeletedTablesResponseBody(
                tableService.searchSoftDeletedTables(databaseId, tableId, page, size, sortBy)))
        .build();
  }

  @Override
  public ApiResponse<Void> purgeSoftDeletedTable(
      String databaseId, String tableId, long purgeAfterMs, String actingPrincipal)
      throws RequestValidationFailureException {
    tablesApiValidator.validatePurgeSoftDeletedTable(databaseId, tableId, purgeAfterMs);
    tableService.purgeSoftDeletedTables(databaseId, tableId, purgeAfterMs, actingPrincipal);
    return ApiResponse.<Void>builder().httpStatus(HttpStatus.NO_CONTENT).build();
  }

  @Override
  public ApiResponse<Void> restoreTable(
      String databaseId, String tableId, long deletedAtMs, String actingPrincipal)
      throws AlreadyExistsException, RequestValidationFailureException,
          TableCountLimitExceededException {
    tablesApiValidator.validateGetTable(databaseId, tableId);
    if (deletedAtMs <= 0) {
      throw new IllegalArgumentException("deletedAtMs must be a positive timestamp");
    }
    tableService.restoreTable(databaseId, tableId, deletedAtMs, actingPrincipal);
    return ApiResponse.<Void>builder().httpStatus(HttpStatus.NO_CONTENT).build();
  }
}
