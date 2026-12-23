package com.linkedin.openhouse.tables.mock;

import com.linkedin.openhouse.common.api.spec.ApiResponse;
import com.linkedin.openhouse.common.exception.AlreadyExistsException;
import com.linkedin.openhouse.common.exception.ClientCapabilityMissingException;
import com.linkedin.openhouse.common.exception.EntityConcurrentModificationException;
import com.linkedin.openhouse.common.exception.HistoricPartitionColumnRemovedException;
import com.linkedin.openhouse.common.exception.InvalidSchemaEvolutionException;
import com.linkedin.openhouse.common.exception.InvalidTableMetadataException;
import com.linkedin.openhouse.common.exception.MetadataRefreshFailureContext;
import com.linkedin.openhouse.common.exception.NoSuchUserTableException;
import com.linkedin.openhouse.common.exception.OpenHouseCommitStateUnknownException;
import com.linkedin.openhouse.common.exception.RequestValidationFailureException;
import com.linkedin.openhouse.common.exception.StorageDependencyUnavailableException;
import com.linkedin.openhouse.common.exception.SystemOnlyLockAccessDeniedException;
import com.linkedin.openhouse.common.exception.TableCountLimitExceededException;
import com.linkedin.openhouse.common.exception.UnprocessableEntityException;
import com.linkedin.openhouse.common.exception.UnsupportedClientOperationException;
import com.linkedin.openhouse.tables.api.handler.TablesApiHandler;
import com.linkedin.openhouse.tables.api.spec.v0.request.CreateUpdateLockRequestBody;
import com.linkedin.openhouse.tables.api.spec.v0.request.CreateUpdateTableRequestBody;
import com.linkedin.openhouse.tables.api.spec.v0.request.UpdateAclPoliciesRequestBody;
import com.linkedin.openhouse.tables.api.spec.v0.request.components.LockReason;
import com.linkedin.openhouse.tables.api.spec.v0.response.GetAclPoliciesResponseBody;
import com.linkedin.openhouse.tables.api.spec.v0.response.GetAllSoftDeletedTablesResponseBody;
import com.linkedin.openhouse.tables.api.spec.v0.response.GetAllTablesResponseBody;
import com.linkedin.openhouse.tables.api.spec.v0.response.GetSoftDeletedTableResponseBody;
import com.linkedin.openhouse.tables.api.spec.v0.response.GetTableResponseBody;
import java.util.ArrayList;
import java.util.List;
import org.springframework.context.annotation.Primary;
import org.springframework.http.HttpStatus;
import org.springframework.security.access.AccessDeniedException;
import org.springframework.security.access.AuthorizationServiceException;
import org.springframework.stereotype.Component;

@Component
@Primary
public class MockTablesApiHandler implements TablesApiHandler {
  @Override
  public ApiResponse<Void> deleteLock(
      String databaseId,
      String tableId,
      LockReason reason,
      String extractAuthenticatedUserPrincipal) {
    return null;
  }

  @Override
  public ApiResponse<GetTableResponseBody> getTable(
      String databaseId, String tableId, String actingPrincipal)
      throws ClientCapabilityMissingException, NoSuchUserTableException,
          SystemOnlyLockAccessDeniedException {
    switch (databaseId) {
      case "d200":
        return ApiResponse.<GetTableResponseBody>builder()
            .httpStatus(HttpStatus.OK)
            .responseBody(RequestConstants.TEST_GET_TABLE_RESPONSE_BODY)
            .build();
      case "d404":
        throw new NoSuchUserTableException(databaseId, tableId);
      case "dnullpointer":
        throw new NullPointerException(); // test for exception handler
      default:
        return null;
    }
  }

  @Override
  public ApiResponse<Void> tableExists(String databaseId, String tableId) {
    switch (databaseId) {
      case "d200":
        return ApiResponse.<Void>builder().httpStatus(HttpStatus.OK).build();
      case "d404":
        return ApiResponse.<Void>builder().httpStatus(HttpStatus.NOT_FOUND).build();
      case "dnullpointer":
        throw new NullPointerException(); // test for exception handler
      default:
        return null;
    }
  }

  @Override
  public ApiResponse<GetAllTablesResponseBody> searchTables(String databaseId)
      throws NoSuchUserTableException {
    switch (databaseId) {
      case "d200":
        return ApiResponse.<GetAllTablesResponseBody>builder()
            .httpStatus(HttpStatus.OK)
            .responseBody(RequestConstants.TEST_GET_ALL_TABLES_RESPONSE_BODY)
            .build();
      case "d404":
        throw new NoSuchUserTableException(databaseId, "");
      default:
        return null;
    }
  }

  @Override
  public ApiResponse<GetAllTablesResponseBody> searchTables(
      String databaseId,
      int page,
      int size,
      String sortBy,
      List<String> fields,
      String actingPrincipal) {
    return null;
  }

  @Override
  public ApiResponse<GetTableResponseBody> createTable(
      String databaseId,
      CreateUpdateTableRequestBody createUpdateTableRequestBody,
      String tableCreator)
      throws AlreadyExistsException, ClientCapabilityMissingException,
          EntityConcurrentModificationException, HistoricPartitionColumnRemovedException,
          InvalidSchemaEvolutionException, NoSuchUserTableException,
          OpenHouseCommitStateUnknownException, RequestValidationFailureException,
          TableCountLimitExceededException, UnsupportedClientOperationException {
    // Mock responses for different databaseIds to emulate different responses.
    switch (databaseId) {
      case "d200":
        return ApiResponse.<GetTableResponseBody>builder()
            .httpStatus(HttpStatus.CREATED)
            .responseBody(RequestConstants.TEST_GET_TABLE_RESPONSE_BODY)
            .build();
      case "d400":
        throw new RequestValidationFailureException();
      case "d404":
        throw new NoSuchUserTableException(databaseId, createUpdateTableRequestBody.getTableId());
      case "d409":
        throw new AlreadyExistsException(
            "Table", String.format("%s.%s", databaseId, createUpdateTableRequestBody.getTableId()));
      case "dException":
        throwTableException(createUpdateTableRequestBody.getTableId());
      default:
        return null;
    }
  }

  @Override
  public ApiResponse<GetTableResponseBody> updateTable(
      String databaseId,
      String tableId,
      CreateUpdateTableRequestBody createUpdateTableRequestBody,
      String tableCreatorUpdator)
      throws AlreadyExistsException, ClientCapabilityMissingException,
          EntityConcurrentModificationException, HistoricPartitionColumnRemovedException,
          InvalidSchemaEvolutionException, NoSuchUserTableException,
          OpenHouseCommitStateUnknownException, RequestValidationFailureException,
          TableCountLimitExceededException, UnsupportedClientOperationException {
    switch (databaseId) {
      case "d200":
        return ApiResponse.<GetTableResponseBody>builder()
            .httpStatus(HttpStatus.OK)
            .responseBody(RequestConstants.TEST_GET_TABLE_RESPONSE_BODY)
            .build();
      case "d201":
        return ApiResponse.<GetTableResponseBody>builder()
            .httpStatus(HttpStatus.CREATED)
            .responseBody(RequestConstants.TEST_GET_TABLE_RESPONSE_BODY)
            .build();
      case "d400":
        throw new RequestValidationFailureException();
      case "d404":
        throw new NoSuchUserTableException(databaseId, tableId);
      case "dException":
        throwTableException(createUpdateTableRequestBody.getTableId());
      default:
        return null;
    }
  }

  @Override
  public ApiResponse<Void> deleteTable(String databaseId, String tableId, String actingPrincipal)
      throws NoSuchUserTableException, RequestValidationFailureException {
    switch (databaseId) {
      case "d204":
        return ApiResponse.<Void>builder().httpStatus(HttpStatus.NO_CONTENT).build();
      case "d400":
        throw new RequestValidationFailureException();
      case "d404":
        throw new NoSuchUserTableException(databaseId, tableId);
      default:
        return null;
    }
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
    switch (fromDatabaseId) {
      case "d204":
        return ApiResponse.<Void>builder().httpStatus(HttpStatus.NO_CONTENT).build();
      case "d400":
        throw new RequestValidationFailureException();
      case "d404":
        throw new NoSuchUserTableException(fromDatabaseId, fromTableId);
      case "d409":
        throw new AlreadyExistsException(fromDatabaseId, fromTableId);
      case "d503":
        throw new AuthorizationServiceException("Internal authz service not available");
      case "d422":
        throw new UnprocessableEntityException("Unprocessable entity");
      default:
        return null;
    }
  }

  @Override
  public ApiResponse<Void> updateAclPolicies(
      String databaseId,
      String tableId,
      UpdateAclPoliciesRequestBody updateAclPoliciesRequestBody,
      String actingPrincipal)
      throws NoSuchUserTableException, RequestValidationFailureException,
          UnsupportedClientOperationException {
    switch (databaseId) {
      case "d204":
        return ApiResponse.<Void>builder().httpStatus(HttpStatus.NO_CONTENT).build();
      case "d400":
        throw new RequestValidationFailureException();
      case "d404":
        throw new NoSuchUserTableException(databaseId, tableId);
      case "d503":
        throw new AuthorizationServiceException("Internal authz service not available");
      case "d422":
        throw new UnprocessableEntityException("Unprocessable entity");
      default:
        return null;
    }
  }

  @Override
  public ApiResponse<GetAclPoliciesResponseBody> getAclPolicies(
      String databaseId, String tableId, String actingPrincipal)
      throws NoSuchUserTableException, RequestValidationFailureException {
    switch (databaseId) {
      case "d200":
        return ApiResponse.<GetAclPoliciesResponseBody>builder()
            .httpStatus(HttpStatus.OK)
            .responseBody(RequestConstants.TEST_GET_ACL_POLICIES_RESPONSE_BODY)
            .build();
      case "d400":
        throw new RequestValidationFailureException();
      case "d404":
        throw new NoSuchUserTableException(databaseId, "");
      case "d503":
        throw new AuthorizationServiceException("Internal authz service not available");
      default:
        return null;
    }
  }

  @Override
  public ApiResponse<GetAclPoliciesResponseBody> getAclPoliciesForUserPrincipal(
      String databaseId, String tableId, String actingPrincipal, String userPrincipal)
      throws NoSuchUserTableException, RequestValidationFailureException {
    switch (databaseId) {
      case "d200":
        return ApiResponse.<GetAclPoliciesResponseBody>builder()
            .httpStatus(HttpStatus.OK)
            .responseBody(RequestConstants.TEST_GET_ACL_POLICIES_RESPONSE_BODY)
            .build();
      case "d400":
        throw new RequestValidationFailureException();
      case "d404":
        throw new NoSuchUserTableException(databaseId, "");
      case "d503":
        throw new AuthorizationServiceException("Internal authz service not available");
      default:
        return null;
    }
  }

  @Override
  public ApiResponse<Void> createLock(
      String databaseId,
      String tableId,
      CreateUpdateLockRequestBody updateLockRequestBody,
      String tableCreatorUpdator)
      throws NoSuchUserTableException, RequestValidationFailureException {
    switch (databaseId) {
      case "d201":
        return ApiResponse.<Void>builder().httpStatus(HttpStatus.CREATED).build();
      case "d400":
        throw new RequestValidationFailureException();
      case "d404":
        throw new NoSuchUserTableException(databaseId, tableId);
      case "d503":
        throw new AuthorizationServiceException("Internal authz service not available");
      case "d422":
        throw new UnprocessableEntityException("Unprocessable entity");
      default:
        return null;
    }
  }

  @Override
  public ApiResponse<Void> deleteLock(
      String databaseId, String tableId, String extractAuthenticatedUserPrincipal)
      throws NoSuchUserTableException, RequestValidationFailureException {
    switch (databaseId) {
      case "d204":
        return ApiResponse.<Void>builder().httpStatus(HttpStatus.NO_CONTENT).build();
      case "d400":
        throw new RequestValidationFailureException();
      case "d404":
        throw new NoSuchUserTableException(databaseId, tableId);
      default:
        return null;
    }
  }

  @Override
  public ApiResponse<GetAllSoftDeletedTablesResponseBody> searchSoftDeletedTables(
      String databaseId, String tableId, int page, int size, String sortBy, String actingPrincipal)
      throws NoSuchUserTableException {
    org.springframework.data.domain.Pageable pageable =
        org.springframework.data.domain.PageRequest.of(page, size);
    switch (databaseId) {
      case "d200":
        // Create an empty page of GetSoftDeletedTableResponseBody
        org.springframework.data.domain.Page<GetSoftDeletedTableResponseBody> emptyPage =
            new org.springframework.data.domain.PageImpl<>(new ArrayList<>(), pageable, 0);

        return ApiResponse.<GetAllSoftDeletedTablesResponseBody>builder()
            .httpStatus(HttpStatus.OK)
            .responseBody(
                GetAllSoftDeletedTablesResponseBody.builder().pageResults(emptyPage).build())
            .build();
      case "d404":
        throw new NoSuchUserTableException(databaseId, tableId);
      case "d403":
        throw new AccessDeniedException("Access denied");
      default:
        return null;
    }
  }

  @Override
  public ApiResponse<Void> purgeSoftDeletedTable(
      String databaseId, String tableId, long purgeAfterMs, String actingPrincipal)
      throws NoSuchUserTableException {
    switch (databaseId) {
      case "d204":
        return ApiResponse.<Void>builder().httpStatus(HttpStatus.NO_CONTENT).build();
      case "d404":
        throw new NoSuchUserTableException(databaseId, tableId);
      case "d403":
        throw new AccessDeniedException("Access denied");
      default:
        return null;
    }
  }

  @Override
  public ApiResponse<Void> restoreTable(
      String databaseId, String tableId, long deletedAtMs, String actingPrincipal)
      throws NoSuchUserTableException, TableCountLimitExceededException {
    switch (databaseId) {
      case "d204":
        return ApiResponse.<Void>builder().httpStatus(HttpStatus.NO_CONTENT).build();
      case "d404":
        throw new NoSuchUserTableException(databaseId, tableId);
      case "d403":
        throw new AccessDeniedException("Access denied");
      default:
        return null;
    }
  }

  @lombok.SneakyThrows
  private void throwTableException(String tableId) {
    switch (tableId) {
      case "entityconcurrentmodificationexception":
        throw new EntityConcurrentModificationException(
            tableId, "Entity Concurrent Modification Exception", new RuntimeException());
      case "openhousecommitstateunknownexception":
        throw new OpenHouseCommitStateUnknownException(
            tableId, "Open House Commit State Unknown Exception", new RuntimeException());
      case "requestvalidationfailureexception":
        throw new RequestValidationFailureException("Request Validation Failure Exception");
      case "unprocessableentityexception":
        throw new UnprocessableEntityException("Unprocessable Entity Exception");
      case "alreadyexistsexception":
        throw new AlreadyExistsException("tableType", "tableId", new RuntimeException());
      case "orgapacheicebergexceptionsalreadyexistsexception":
        throw new org.apache.iceberg.exceptions.AlreadyExistsException("Already Exists Exception");
      case "invalidschemaevolutionexception":
        throw new InvalidSchemaEvolutionException(
            "Invalid Schema Evolution Exception", "oldSchema", "newSchema");
      case "historicpartitioncolumnremovedexception":
        throw new HistoricPartitionColumnRemovedException("id");
      case "unsupportedclientoperationexception":
        throw new UnsupportedClientOperationException(
            UnsupportedClientOperationException.Operation.ALTER_TABLE_TYPE,
            "Unsupported Client Operation Exception");
      case "accessdeniedexception":
        throw new AccessDeniedException("Access Denied Exception");
      case "invalidtablemetadataexception":
        throw new InvalidTableMetadataException(
            "testDb", "testTable", "corrupt metadata", new RuntimeException());
      case "metadataillegalargumentexception":
        IllegalArgumentException metadataFailure =
            new IllegalArgumentException("Invalid stored schema");
        MetadataRefreshFailureContext.mark(metadataFailure);
        throw metadataFailure;
      case "unrelatedillegalargumentexception":
        MetadataRefreshFailureContext.mark(
            new IllegalArgumentException("Previously handled metadata failure"));
        throw new IllegalArgumentException("Invalid caller input");
      case "metadatafilenotfoundexception":
        throw new java.io.FileNotFoundException("Missing metadata");
      case "metadatanotfoundexception":
        throw new org.apache.iceberg.exceptions.NotFoundException("Missing metadata");
      case "metadatavalidationexception":
        throw new org.apache.iceberg.exceptions.ValidationException("Inconsistent metadata");
      case "storagedependencyunavailableexception":
        throw new StorageDependencyUnavailableException(
            "testDb", "testTable", "transient storage failure", new RuntimeException());
      case "illegalstateexception":
        throw new IllegalStateException("Illegal State Exception");
      case "authorizationserviceexception":
        throw new AuthorizationServiceException("Authorization Service Exception");
      case "exception":
        throw new RuntimeException(tableId + "Exception");
      default:
        throw new RuntimeException("Unknown tableId: " + tableId);
    }
  }
}
