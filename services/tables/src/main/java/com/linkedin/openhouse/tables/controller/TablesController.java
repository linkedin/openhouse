package com.linkedin.openhouse.tables.controller;

import static com.linkedin.openhouse.common.security.AuthenticationUtils.*;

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
import com.linkedin.openhouse.tables.authorization.Privileges;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.Parameter;
import io.swagger.v3.oas.annotations.media.Schema;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.responses.ApiResponses;
import java.util.List;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.ResponseEntity;
import org.springframework.security.access.annotation.Secured;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PatchMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/**
 * TablesController is the controller class for the Tables API. This class is responsible for
 * handling all the API requests that are common across different Table formats. The class uses the
 * TablesApiHandler to delegate the request to the service layer.
 */
@RestController
public class TablesController {

  @Autowired private TablesApiHandler tablesApiHandler;

  @Operation(
      summary = "Get Table in a Database",
      description =
          "Returns a Table resource identified by tableId in the database identified by databaseId.",
      tags = {"Table"})
  @ApiResponses(
      value = {
        @ApiResponse(responseCode = "200", description = "Table GET: OK"),
        @ApiResponse(responseCode = "401", description = "Table GET: UNAUTHORIZED"),
        @ApiResponse(responseCode = "403", description = "Table GET: FORBIDDEN"),
        @ApiResponse(responseCode = "404", description = "Table GET: NOT_FOUND")
      })
  @GetMapping(
      value = {
        "/v0/databases/{databaseId}/tables/{tableId}",
        "/v1/databases/{databaseId}/tables/{tableId}"
      },
      produces = {"application/json"})
  @Secured(value = Privileges.Privilege.GET_TABLE_METADATA)
  public ResponseEntity<GetTableResponseBody> getTable(
      @Parameter(description = "Database ID", required = true) @PathVariable String databaseId,
      @Parameter(description = "Table ID", required = true) @PathVariable String tableId)
      throws ClientCapabilityMissingException, NoSuchUserTableException,
          RequestValidationFailureException, SystemOnlyLockAccessDeniedException {

    com.linkedin.openhouse.common.api.spec.ApiResponse<GetTableResponseBody> apiResponse =
        tablesApiHandler.getTable(databaseId, tableId, extractAuthenticatedUserPrincipal());

    return new ResponseEntity<>(
        apiResponse.getResponseBody(), apiResponse.getHttpHeaders(), apiResponse.getHttpStatus());
  }

  @Operation(
      summary = "Check if a Table exists in a Database",
      description =
          "Returns HTTP 200 if the Table identified by tableId exists in the database identified by "
              + "databaseId, and HTTP 404 otherwise.",
      tags = {"Table"})
  @ApiResponses(
      value = {
        @ApiResponse(responseCode = "200", description = "Table EXISTS: OK"),
        @ApiResponse(responseCode = "401", description = "Table EXISTS: UNAUTHORIZED"),
        @ApiResponse(responseCode = "404", description = "Table EXISTS: NOT_FOUND")
      })
  @GetMapping(
      value = {
        "/v0/databases/{databaseId}/tables/{tableId}/exists",
        "/v1/databases/{databaseId}/tables/{tableId}/exists"
      },
      produces = {"application/json"})
  public ResponseEntity<Void> tableExists(
      @Parameter(description = "Database ID", required = true) @PathVariable String databaseId,
      @Parameter(description = "Table ID", required = true) @PathVariable String tableId)
      throws RequestValidationFailureException {

    com.linkedin.openhouse.common.api.spec.ApiResponse<Void> apiResponse =
        tablesApiHandler.tableExists(databaseId, tableId);

    return new ResponseEntity<>(
        apiResponse.getResponseBody(), apiResponse.getHttpHeaders(), apiResponse.getHttpStatus());
  }

  @Operation(
      summary = "Search Tables in a Database",
      description =
          "Returns a list of Table resources present in a database. Only filter supported is 'database_id'.",
      tags = {"Table"})
  @ApiResponses(
      value = {
        @ApiResponse(responseCode = "200", description = "Table SEARCH: OK"),
        @ApiResponse(responseCode = "400", description = "Table SEARCH: BAD_REQUEST"),
        @ApiResponse(responseCode = "401", description = "Table SEARCH: UNAUTHORIZED"),
        @ApiResponse(responseCode = "403", description = "Table SEARCH: FORBIDDEN"),
        @ApiResponse(responseCode = "404", description = "Table SEARCH: NOT_FOUND")
      })
  @PostMapping(
      value = {
        "/v0/databases/{databaseId}/tables/search",
        "/v1/databases/{databaseId}/tables/search"
      },
      produces = {"application/json"})
  public ResponseEntity<GetAllTablesResponseBody> searchTables(
      @Parameter(description = "Database ID", required = true) @PathVariable String databaseId)
      throws NoSuchUserTableException, RequestValidationFailureException {

    com.linkedin.openhouse.common.api.spec.ApiResponse<GetAllTablesResponseBody> apiResponse =
        tablesApiHandler.searchTables(databaseId);

    return new ResponseEntity<>(
        apiResponse.getResponseBody(), apiResponse.getHttpHeaders(), apiResponse.getHttpStatus());
  }

  @Operation(
      summary = "Paginated Search Tables in a Database",
      description =
          "Returns a Page of Table resources present in a database. Only filter supported is 'database_id'.",
      tags = {"Table"})
  @ApiResponses(
      value = {
        @ApiResponse(responseCode = "200", description = "Table SEARCH: OK"),
        @ApiResponse(responseCode = "400", description = "Table SEARCH: BAD_REQUEST"),
        @ApiResponse(responseCode = "401", description = "Table SEARCH: UNAUTHORIZED"),
        @ApiResponse(responseCode = "403", description = "Table SEARCH: FORBIDDEN"),
        @ApiResponse(responseCode = "404", description = "Table SEARCH: NOT_FOUND")
      })
  @PostMapping(
      value = {"/v2/databases/{databaseId}/tables/search"},
      produces = {"application/json"})
  public ResponseEntity<GetAllTablesResponseBody> searchTablesPaginated(
      @Parameter(description = "Database ID", required = true) @PathVariable String databaseId,
      @RequestParam(required = false, defaultValue = "0") int page,
      @RequestParam(required = false, defaultValue = "50") int size,
      @RequestParam(required = false) String sortBy,
      @Parameter(
              description =
                  "Optional list of GetTableResponseBody field names to populate beyond the "
                      + "identifiers (databaseId, tableId). Requires GET_TABLE_METADATA on the "
                      + "database when set. Supported values: \"tableLocation\". Accepts "
                      + "comma-separated (?fields=a,b) or repeated (?fields=a&fields=b) values.")
          @RequestParam(name = "fields", required = false)
          List<String> fields)
      throws RequestValidationFailureException {

    com.linkedin.openhouse.common.api.spec.ApiResponse<GetAllTablesResponseBody> apiResponse =
        tablesApiHandler.searchTables(
            databaseId, page, size, sortBy, fields, extractAuthenticatedUserPrincipal());

    return new ResponseEntity<>(
        apiResponse.getResponseBody(), apiResponse.getHttpHeaders(), apiResponse.getHttpStatus());
  }

  @Operation(
      summary = "Create a Table",
      description = "Creates and returns a Table resource in a database identified by databaseId",
      tags = {"Table"})
  @ApiResponses(
      value = {
        @ApiResponse(responseCode = "201", description = "Table POST: CREATED"),
        @ApiResponse(responseCode = "400", description = "Table POST: BAD_REQUEST"),
        @ApiResponse(responseCode = "401", description = "Table POST: UNAUTHORIZED"),
        @ApiResponse(responseCode = "403", description = "Table POST: FORBIDDEN"),
        @ApiResponse(responseCode = "404", description = "Table POST: DB_NOT_FOUND"),
        @ApiResponse(responseCode = "409", description = "Table POST: TBL_EXISTS"),
        @ApiResponse(responseCode = "422", description = "Table POST: DATABASE_TABLE_LIMIT_REACHED")
      })
  @PostMapping(
      value = {"/v0/databases/{databaseId}/tables", "/v1/databases/{databaseId}/tables"},
      produces = {"application/json"},
      consumes = {"application/json"})
  public ResponseEntity<GetTableResponseBody> createTable(
      @Parameter(description = "Database ID", required = true) @PathVariable String databaseId,
      @Parameter(
              description = "Request containing details of the Table to be created",
              required = true,
              schema = @Schema(implementation = CreateUpdateTableRequestBody.class))
          @RequestBody
          CreateUpdateTableRequestBody createUpdateTableRequestBody)
      throws AlreadyExistsException, ClientCapabilityMissingException,
          EntityConcurrentModificationException, HistoricPartitionColumnRemovedException,
          InvalidSchemaEvolutionException, NoSuchUserTableException,
          OpenHouseCommitStateUnknownException, RequestValidationFailureException,
          TableCountLimitExceededException, UnsupportedClientOperationException {

    com.linkedin.openhouse.common.api.spec.ApiResponse<GetTableResponseBody> apiResponse =
        tablesApiHandler.createTable(
            databaseId, createUpdateTableRequestBody, extractAuthenticatedUserPrincipal());

    return new ResponseEntity<>(
        apiResponse.getResponseBody(), apiResponse.getHttpHeaders(), apiResponse.getHttpStatus());
  }

  @Operation(
      summary = "Update a Table",
      description =
          "Updates or creates a Table and returns the Table resources. If the table does not exist, it will "
              + "be created. If the table exists, it will be updated.",
      tags = {"Table"})
  @ApiResponses(
      value = {
        @ApiResponse(responseCode = "200", description = "Table PUT: UPDATED"),
        @ApiResponse(responseCode = "201", description = "Table PUT: CREATED"),
        @ApiResponse(responseCode = "400", description = "Table PUT: BAD_REQUEST"),
        @ApiResponse(responseCode = "401", description = "Table PUT: UNAUTHORIZED"),
        @ApiResponse(responseCode = "403", description = "Table PUT: FORBIDDEN"),
        @ApiResponse(responseCode = "404", description = "Table PUT: DB_NOT_FOUND"),
        @ApiResponse(responseCode = "422", description = "Table PUT: DATABASE_TABLE_LIMIT_REACHED")
      })
  @PutMapping(
      value = {
        "/v0/databases/{databaseId}/tables/{tableId}",
        "/v1/databases/{databaseId}/tables/{tableId}"
      },
      produces = {"application/json"},
      consumes = {"application/json"})
  public ResponseEntity<GetTableResponseBody> updateTable(
      @Parameter(description = "Database ID", required = true) @PathVariable String databaseId,
      @Parameter(description = "Table ID", required = true) @PathVariable String tableId,
      @Parameter(
              description = "Request containing details of the Table to be created/updated",
              required = true,
              schema = @Schema(implementation = CreateUpdateTableRequestBody.class))
          @RequestBody
          CreateUpdateTableRequestBody createUpdateTableRequestBody)
      throws AlreadyExistsException, ClientCapabilityMissingException,
          EntityConcurrentModificationException, HistoricPartitionColumnRemovedException,
          InvalidSchemaEvolutionException, NoSuchUserTableException,
          OpenHouseCommitStateUnknownException, RequestValidationFailureException,
          TableCountLimitExceededException, UnsupportedClientOperationException {

    com.linkedin.openhouse.common.api.spec.ApiResponse<GetTableResponseBody> apiResponse =
        tablesApiHandler.updateTable(
            databaseId, tableId, createUpdateTableRequestBody, extractAuthenticatedUserPrincipal());

    return new ResponseEntity<>(
        apiResponse.getResponseBody(), apiResponse.getHttpHeaders(), apiResponse.getHttpStatus());
  }

  @Operation(
      summary = "DELETE Table",
      description = "Deletes a table resource",
      tags = {"Table"})
  @ApiResponses(
      value = {
        @ApiResponse(responseCode = "204", description = "Table DELETE: NO_CONTENT"),
        @ApiResponse(responseCode = "400", description = "Table DELETE: BAD_REQUEST"),
        @ApiResponse(responseCode = "401", description = "Table DELETE: UNAUTHORIZED"),
        @ApiResponse(responseCode = "403", description = "Table DELETE: FORBIDDEN"),
        @ApiResponse(responseCode = "404", description = "Table DELETE: TBL_DB_NOT_FOUND")
      })
  @DeleteMapping(
      value = {
        "/v0/databases/{databaseId}/tables/{tableId}",
        "/v1/databases/{databaseId}/tables/{tableId}"
      })
  public ResponseEntity<Void> deleteTable(
      @Parameter(description = "Database ID", required = true) @PathVariable String databaseId,
      @Parameter(description = "Table ID", required = true) @PathVariable String tableId)
      throws NoSuchUserTableException, RequestValidationFailureException {

    com.linkedin.openhouse.common.api.spec.ApiResponse<Void> apiResponse =
        tablesApiHandler.deleteTable(databaseId, tableId, extractAuthenticatedUserPrincipal());

    return new ResponseEntity<>(
        apiResponse.getResponseBody(), apiResponse.getHttpHeaders(), apiResponse.getHttpStatus());
  }

  @Operation(
      summary = "RENAME Table",
      description = "Renames a table resource",
      tags = {"Table"})
  @ApiResponses(
      value = {
        @ApiResponse(responseCode = "204", description = "Table RENAME: NO_CONTENT"),
        @ApiResponse(responseCode = "400", description = "Table RENAME: BAD_REQUEST"),
        @ApiResponse(responseCode = "401", description = "Table RENAME: UNAUTHORIZED"),
        @ApiResponse(responseCode = "403", description = "Table RENAME: FORBIDDEN"),
        @ApiResponse(responseCode = "404", description = "Table RENAME: TBL_DB_NOT_FOUND"),
        @ApiResponse(responseCode = "409", description = "Table RENAME: TBL_EXISTS")
      })
  @PatchMapping(value = {"/v1/databases/{fromDatabaseId}/tables/{fromTableId}/rename"})
  public ResponseEntity<Void> renameTable(
      @Parameter(description = "Database ID", required = true) @PathVariable String fromDatabaseId,
      @Parameter(description = "Table ID", required = true) @PathVariable String fromTableId,
      @RequestParam(value = "toDatabaseId") String toDatabaseId,
      @RequestParam(value = "toTableId") String toTableId)
      throws AlreadyExistsException, NoSuchUserTableException, RequestValidationFailureException,
          UnsupportedClientOperationException {

    com.linkedin.openhouse.common.api.spec.ApiResponse<Void> apiResponse =
        tablesApiHandler.renameTable(
            fromDatabaseId,
            fromTableId,
            toDatabaseId,
            toTableId,
            extractAuthenticatedUserPrincipal());

    return new ResponseEntity<>(
        apiResponse.getResponseBody(), apiResponse.getHttpHeaders(), apiResponse.getHttpStatus());
  }

  @Operation(
      summary = "Get AclPolicies for Table",
      description =
          "Returns principal to role mappings on Table resource identified by databaseId and tableId.",
      tags = {"Table"})
  @ApiResponses(
      value = {
        @ApiResponse(responseCode = "200", description = "AclPolicies GET: OK"),
        @ApiResponse(responseCode = "400", description = "AclPolicies GET: BAD_REQUEST"),
        @ApiResponse(responseCode = "401", description = "AclPolicies GET: UNAUTHORIZED"),
        @ApiResponse(responseCode = "403", description = "AclPolicies GET: FORBIDDEN"),
        @ApiResponse(responseCode = "404", description = "AclPolicies GET: TABLE_NOT_FOUND")
      })
  @GetMapping(
      value = {
        "/v0/databases/{databaseId}/tables/{tableId}/aclPolicies",
        "/v1/databases/{databaseId}/tables/{tableId}/aclPolicies"
      },
      produces = {"application/json"})
  public ResponseEntity<GetAclPoliciesResponseBody> getAclPolicies(
      @Parameter(description = "Database ID", required = true) @PathVariable String databaseId,
      @Parameter(description = "Table ID", required = true) @PathVariable String tableId)
      throws NoSuchUserTableException, RequestValidationFailureException {
    com.linkedin.openhouse.common.api.spec.ApiResponse<? extends GetAclPoliciesResponseBody>
        apiResponse =
            tablesApiHandler.getAclPolicies(
                databaseId, tableId, extractAuthenticatedUserPrincipal());
    return new ResponseEntity<>(
        apiResponse.getResponseBody(), apiResponse.getHttpHeaders(), apiResponse.getHttpStatus());
  }

  @Operation(
      summary = "Update AclPolicies for Table",
      description = "Updates role for principal on Table identified by databaseId and tableId",
      tags = {"Table"})
  @ApiResponses(
      value = {
        @ApiResponse(responseCode = "204", description = "AclPolicies PATCH: NO_CONTENT"),
        @ApiResponse(responseCode = "400", description = "AclPolicies PATCH: BAD_REQUEST"),
        @ApiResponse(responseCode = "401", description = "AclPolicies PATCH: UNAUTHORIZED"),
        @ApiResponse(responseCode = "403", description = "AclPolicies PATCH: FORBIDDEN"),
        @ApiResponse(responseCode = "404", description = "AclPolicies PATCH: TABLE_NOT_FOUND")
      })
  @PatchMapping(
      value = {
        "/v0/databases/{databaseId}/tables/{tableId}/aclPolicies",
        "/v1/databases/{databaseId}/tables/{tableId}/aclPolicies"
      },
      produces = {"application/json"})
  public ResponseEntity<Void> updateAclPolicies(
      @Parameter(description = "Database ID", required = true) @PathVariable String databaseId,
      @Parameter(description = "Table ID", required = true) @PathVariable String tableId,
      @Parameter(
              description = "Request containing aclPolicy of the Table to be created/updated",
              required = true,
              schema = @Schema(implementation = UpdateAclPoliciesRequestBody.class))
          @RequestBody
          UpdateAclPoliciesRequestBody updateAclPoliciesRequestBody)
      throws NoSuchUserTableException, RequestValidationFailureException,
          UnsupportedClientOperationException {

    com.linkedin.openhouse.common.api.spec.ApiResponse<Void> apiResponse =
        tablesApiHandler.updateAclPolicies(
            databaseId, tableId, updateAclPoliciesRequestBody, extractAuthenticatedUserPrincipal());
    return new ResponseEntity<>(
        apiResponse.getResponseBody(), apiResponse.getHttpHeaders(), apiResponse.getHttpStatus());
  }

  @Operation(
      summary = "Get AclPolicies for user principal on a table",
      description =
          "Returns role mappings, access information for a principal on resource identified by databaseId and tableId.",
      tags = {"Table"})
  @ApiResponses(
      value = {
        @ApiResponse(responseCode = "200", description = "AclPolicies GET: OK"),
        @ApiResponse(responseCode = "400", description = "AclPolicies GET: BAD_REQUEST"),
        @ApiResponse(responseCode = "401", description = "AclPolicies GET: UNAUTHORIZED"),
        @ApiResponse(responseCode = "403", description = "AclPolicies GET: FORBIDDEN"),
        @ApiResponse(responseCode = "404", description = "AclPolicies GET: TABLE_NOT_FOUND")
      })
  @GetMapping(
      value = {
        "/v0/databases/{databaseId}/tables/{tableId}/aclPolicies/{principal}",
        "/v1/databases/{databaseId}/tables/{tableId}/aclPolicies/{principal}"
      },
      produces = {"application/json"})
  public ResponseEntity<GetAclPoliciesResponseBody> getAclPoliciesForUserPrincipal(
      @Parameter(description = "Database ID", required = true) @PathVariable String databaseId,
      @Parameter(description = "Table ID", required = true) @PathVariable String tableId,
      @Parameter(description = "Principal", required = true) @PathVariable String principal)
      throws NoSuchUserTableException, RequestValidationFailureException {
    com.linkedin.openhouse.common.api.spec.ApiResponse<GetAclPoliciesResponseBody> apiResponse =
        tablesApiHandler.getAclPoliciesForUserPrincipal(
            databaseId, tableId, extractAuthenticatedUserPrincipal(), principal);
    return new ResponseEntity<>(
        apiResponse.getResponseBody(), apiResponse.getHttpHeaders(), apiResponse.getHttpStatus());
  }

  @Operation(
      summary = "Create lock on Table",
      description =
          "Looks up the table by name. When expectedTableUUID or expectedCreationTime is supplied, "
              + "every supplied value must match. "
              + "Older servers ignore these fields; upgrade all serving instances before relying on them.",
      tags = {"Table"})
  @ApiResponses(
      value = {
        @ApiResponse(responseCode = "201", description = "lock POST: CREATED"),
        @ApiResponse(responseCode = "400", description = "lock POST: BAD_REQUEST"),
        @ApiResponse(responseCode = "401", description = "lock POST: UNAUTHORIZED"),
        @ApiResponse(responseCode = "403", description = "lock POST: FORBIDDEN"),
        @ApiResponse(responseCode = "404", description = "lock POST: TABLE_NOT_FOUND"),
        @ApiResponse(responseCode = "409", description = "Lock conflict or table identity changed")
      })
  @PostMapping(
      value = {"/v1/databases/{databaseId}/tables/{tableId}/lock"},
      produces = {"application/json"})
  public ResponseEntity<Void> createLock(
      @Parameter(description = "Database ID", required = true) @PathVariable String databaseId,
      @Parameter(description = "Table ID", required = true) @PathVariable String tableId,
      @Parameter(
              description = "Request containing locked state of the Table to be created/updated",
              required = true,
              schema = @Schema(implementation = CreateUpdateLockRequestBody.class))
          @RequestBody
          CreateUpdateLockRequestBody createUpdateLockRequestBody)
      throws AlreadyExistsException, EntityConcurrentModificationException,
          HistoricPartitionColumnRemovedException, InvalidSchemaEvolutionException,
          LockConflictException, NoSuchUserTableException, OpenHouseCommitStateUnknownException,
          RequestValidationFailureException, TableCountLimitExceededException,
          UnsupportedClientOperationException {

    com.linkedin.openhouse.common.api.spec.ApiResponse<Void> apiResponse =
        tablesApiHandler.createLock(
            databaseId, tableId, createUpdateLockRequestBody, extractAuthenticatedUserPrincipal());
    return new ResponseEntity<>(
        apiResponse.getResponseBody(), apiResponse.getHttpHeaders(), apiResponse.getHttpStatus());
  }

  @Operation(
      summary = "Delete lock on Table",
      description = "Delete lock on a table identified by databaseId and tableId",
      tags = {"Table"})
  @ApiResponses(
      value = {
        @ApiResponse(responseCode = "204", description = "lock PATCH: NO_CONTENT"),
        @ApiResponse(responseCode = "400", description = "lock PATCH: BAD_REQUEST"),
        @ApiResponse(responseCode = "401", description = "lock PATCH: UNAUTHORIZED"),
        @ApiResponse(responseCode = "403", description = "lock PATCH: FORBIDDEN"),
        @ApiResponse(responseCode = "404", description = "lock PATCH: TABLE_NOT_FOUND")
      })
  @DeleteMapping(
      value = {"/v1/databases/{databaseId}/tables/{tableId}/lock"},
      produces = {"application/json"})
  public ResponseEntity<Void> deleteLock(
      @Parameter(description = "Database ID", required = true) @PathVariable String databaseId,
      @Parameter(description = "Table ID", required = true) @PathVariable String tableId)
      throws AlreadyExistsException, EntityConcurrentModificationException,
          HistoricPartitionColumnRemovedException, InvalidSchemaEvolutionException,
          LockConflictException, NoSuchUserTableException, OpenHouseCommitStateUnknownException,
          RequestValidationFailureException, TableCountLimitExceededException,
          UnsupportedClientOperationException {
    com.linkedin.openhouse.common.api.spec.ApiResponse<Void> apiResponse =
        tablesApiHandler.deleteLock(databaseId, tableId, extractAuthenticatedUserPrincipal());
    return new ResponseEntity<>(
        apiResponse.getResponseBody(), apiResponse.getHttpHeaders(), apiResponse.getHttpStatus());
  }

  @Operation(
      summary = "Delete a lock by reason",
      description = "Requires existing LOCK_ADMIN authorization and a matching active lock reason.",
      tags = {"Table"})
  @ApiResponses(
      value = {
        @ApiResponse(responseCode = "204", description = "lock DELETE: NO_CONTENT"),
        @ApiResponse(responseCode = "400", description = "lock DELETE: BAD_REQUEST"),
        @ApiResponse(responseCode = "401", description = "lock DELETE: UNAUTHORIZED"),
        @ApiResponse(responseCode = "403", description = "lock DELETE: FORBIDDEN"),
        @ApiResponse(responseCode = "404", description = "lock DELETE: TABLE_NOT_FOUND"),
        @ApiResponse(responseCode = "409", description = "lock DELETE: REASON_CONFLICT")
      })
  @DeleteMapping(
      value = {"/v1/databases/{databaseId}/tables/{tableId}/lock/{reason}"},
      produces = {"application/json"})
  public ResponseEntity<Void> deleteLockByReason(
      @Parameter(description = "Database ID", required = true) @PathVariable String databaseId,
      @Parameter(description = "Table ID", required = true) @PathVariable String tableId,
      @Parameter(description = "Expected lock reason", required = true) @PathVariable
          LockReason reason)
      throws AlreadyExistsException, EntityConcurrentModificationException,
          HistoricPartitionColumnRemovedException, InvalidSchemaEvolutionException,
          LockConflictException, NoSuchUserTableException, OpenHouseCommitStateUnknownException,
          RequestValidationFailureException, TableCountLimitExceededException,
          UnsupportedClientOperationException {
    com.linkedin.openhouse.common.api.spec.ApiResponse<Void> apiResponse =
        tablesApiHandler.deleteLock(
            databaseId, tableId, reason, extractAuthenticatedUserPrincipal());
    return new ResponseEntity<>(
        apiResponse.getResponseBody(), apiResponse.getHttpHeaders(), apiResponse.getHttpStatus());
  }

  @Operation(
      summary = "Search Soft Deleted Tables",
      description =
          "Returns a paginated list of soft deleted tables in the database identified by databaseId.",
      tags = {"Table"})
  @ApiResponses(
      value = {
        @ApiResponse(responseCode = "200", description = "Soft Deleted Tables SEARCH: OK"),
        @ApiResponse(responseCode = "400", description = "Soft Deleted Tables SEARCH: BAD REQUEST"),
        @ApiResponse(
            responseCode = "401",
            description = "Soft Deleted Tables SEARCH: UNAUTHORIZED"),
        @ApiResponse(responseCode = "403", description = "Soft Deleted Tables SEARCH: FORBIDDEN"),
        @ApiResponse(
            responseCode = "500",
            description = "Soft Deleted Tables SEARCH: INTERNAL SERVER ERROR")
      })
  @GetMapping(value = "/v1/databases/{databaseId}/softDeletedTables")
  public ResponseEntity<GetAllSoftDeletedTablesResponseBody> searchSoftDeletedTables(
      @Parameter(description = "Database ID") @PathVariable String databaseId,
      @Parameter(description = "Table ID to filter by") @RequestParam(required = false)
          String tableId,
      @Parameter(description = "Page number") @RequestParam(defaultValue = "0") int page,
      @Parameter(description = "Page size") @RequestParam(defaultValue = "10") int size,
      @Parameter(description = "Sort by field (e.g., 'deletedAtMs', 'tableId', 'purgeAfterMs')")
          @RequestParam(required = false)
          String sortBy)
      throws NoSuchUserTableException, RequestValidationFailureException {
    com.linkedin.openhouse.common.api.spec.ApiResponse<GetAllSoftDeletedTablesResponseBody>
        apiResponse =
            tablesApiHandler.searchSoftDeletedTables(
                databaseId, tableId, page, size, sortBy, extractAuthenticatedUserPrincipal());
    return new ResponseEntity<>(
        apiResponse.getResponseBody(), apiResponse.getHttpHeaders(), apiResponse.getHttpStatus());
  }

  @Operation(
      summary = "Purge Soft Deleted Table",
      description =
          "Permanently deletes a soft deleted table identified by tableId in the database identified by databaseId if it was deleted before purgeAfterMs.",
      tags = {"Table"})
  @ApiResponses(
      value = {
        @ApiResponse(responseCode = "204", description = "Soft Deleted Table PURGE: NO CONTENT"),
        @ApiResponse(responseCode = "400", description = "Soft Deleted Table PURGE: BAD REQUEST"),
        @ApiResponse(responseCode = "401", description = "Soft Deleted Table PURGE: UNAUTHORIZED"),
        @ApiResponse(responseCode = "403", description = "Soft Deleted Table PURGE: FORBIDDEN"),
        @ApiResponse(responseCode = "404", description = "Soft Deleted Table PURGE: NOT FOUND"),
        @ApiResponse(
            responseCode = "500",
            description = "Soft Deleted Table PURGE: INTERNAL SERVER ERROR")
      })
  @DeleteMapping(value = "/v1/databases/{databaseId}/tables/{tableId}/purge")
  public ResponseEntity<Void> purgeSoftDeletedTable(
      @Parameter(description = "Database ID") @PathVariable String databaseId,
      @Parameter(description = "Table ID") @PathVariable String tableId,
      @Parameter(description = "Unix timestamp in milliseconds after which tables should be purged")
          @RequestParam(value = "purgeAfterMs")
          long purgeAfterMs)
      throws NoSuchUserTableException, RequestValidationFailureException {
    com.linkedin.openhouse.common.api.spec.ApiResponse<Void> apiResponse =
        tablesApiHandler.purgeSoftDeletedTable(
            databaseId, tableId, purgeAfterMs, extractAuthenticatedUserPrincipal());
    return new ResponseEntity<>(
        apiResponse.getResponseBody(), apiResponse.getHttpHeaders(), apiResponse.getHttpStatus());
  }

  @Operation(
      summary = "Restore Soft Deleted Table",
      description =
          "Restores a soft deleted table identified by tableId, databaseId, and deletedAtMs",
      tags = {"Table"})
  @ApiResponses(
      value = {
        @ApiResponse(responseCode = "204", description = "Soft Deleted Table RESTORE: NO CONTENT"),
        @ApiResponse(responseCode = "400", description = "Soft Deleted Table RESTORE: BAD REQUEST"),
        @ApiResponse(
            responseCode = "401",
            description = "Soft Deleted Table RESTORE: UNAUTHORIZED"),
        @ApiResponse(responseCode = "403", description = "Soft Deleted Table RESTORE: FORBIDDEN"),
        @ApiResponse(responseCode = "404", description = "Soft Deleted Table RESTORE: NOT FOUND"),
        @ApiResponse(
            responseCode = "422",
            description = "Soft Deleted Table RESTORE: DATABASE_TABLE_LIMIT_REACHED"),
        @ApiResponse(
            responseCode = "500",
            description = "Soft Deleted Table RESTORE: INTERNAL SERVER ERROR")
      })
  @PutMapping(value = "/v1/databases/{databaseId}/tables/{tableId}/restore")
  public ResponseEntity<Void> restoreTable(
      @Parameter(description = "Database ID") @PathVariable String databaseId,
      @Parameter(description = "Table ID") @PathVariable String tableId,
      @Parameter(description = "Deleted at timestamp in milliseconds")
          @RequestParam(value = "deletedAtMs")
          long deletedAtMs)
      throws AlreadyExistsException, NoSuchUserTableException, RequestValidationFailureException,
          TableCountLimitExceededException {
    com.linkedin.openhouse.common.api.spec.ApiResponse<Void> apiResponse =
        tablesApiHandler.restoreTable(
            databaseId, tableId, deletedAtMs, extractAuthenticatedUserPrincipal());
    return new ResponseEntity<>(
        apiResponse.getResponseBody(), apiResponse.getHttpHeaders(), apiResponse.getHttpStatus());
  }
}
