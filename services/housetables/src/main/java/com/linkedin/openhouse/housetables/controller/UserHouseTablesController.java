package com.linkedin.openhouse.housetables.controller;

import com.linkedin.openhouse.housetables.api.handler.OpenHouseSoftDeletedUserTableHtsApiHandler;
import com.linkedin.openhouse.housetables.api.handler.OpenHouseUserTableHtsApiHandler;
import com.linkedin.openhouse.housetables.api.handler.SoftDeletedUserTableHtsApiHandler;
import com.linkedin.openhouse.housetables.api.handler.UserTableHtsApiHandler;
import com.linkedin.openhouse.housetables.api.spec.model.SoftDeletedUserTableKey;
import com.linkedin.openhouse.housetables.api.spec.model.UserTable;
import com.linkedin.openhouse.housetables.api.spec.model.UserTableKey;
import com.linkedin.openhouse.housetables.api.spec.request.CreateUpdateEntityRequestBody;
import com.linkedin.openhouse.housetables.api.spec.response.EntityResponseBody;
import com.linkedin.openhouse.housetables.api.spec.response.GetAllEntityResponseBody;
import com.linkedin.openhouse.housetables.api.validator.HtsEntityTypeValidator;
import com.linkedin.openhouse.housetables.dto.mapper.UserTablesMapper;
import com.linkedin.openhouse.housetables.model.EntityType;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.Parameter;
import io.swagger.v3.oas.annotations.headers.Header;
import io.swagger.v3.oas.annotations.media.Schema;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.responses.ApiResponses;
import java.util.Map;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PatchMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/**
 * UserHouseTablesController is the controller class for the /hts/tables endpoint. This class is
 * responsible for handling all the API requests that are specific to user tables. This API is
 * leveraged by Tables Service to persist Table metadata. The class uses UserTableHtsApiHandler to
 * delegate the request to the service layer.
 */
@RestController
public class UserHouseTablesController {
  private static final String HTS_TABLES_GENERAL_ENDPOINT = "/hts/tables";
  private static final String HTS_TABLES_GENERAL_ENDPOINT_V1 = "/v1/hts/tables";
  private static final String HTS_TABLES_QUERY_ENDPOINT = "/hts/tables/query";
  private static final String HTS_TABLES_QUERY_ENDPOINT_V1 = "/v1/hts/tables/query";
  private static final String HTS_TABLES_QUERY_ENDPOINT_SOFT_DELETED =
      "/hts/tables/querySoftDeleted";
  private static final String HTS_TABLES_QUERY_ENDPOINT_SOFT_DELETED_EXPIRED =
      "/hts/tables/querySoftDeletedExpired";
  private static final String HTS_TABLES_RENAME_ENDPOINT = "/hts/tables/rename";
  private static final String HTS_TABLES_RESTORE_ENDPOINT = "/hts/tables/restore";
  private static final String HTS_TABLES_PURGE_ENDPOINT = "/hts/tables/purge";
  private static final String HTS_TABLES_PURGE_VERSION_ENDPOINT = "/hts/tables/purge/version";
  private static final String HTS_TABLES_PURGE_CLAIM_ENDPOINT = "/hts/tables/purge/claim";
  private static final String HTS_ENTITIES_GENERAL_ENDPOINT = "/hts/entities";
  private static final String HTS_VIEWS_GENERAL_ENDPOINT = "/hts/views";
  private static final String HTS_VIEWS_QUERY_ENDPOINT_V1 = "/v1/hts/views/query";

  @Autowired private UserTableHtsApiHandler tableHtsApiHandler;

  @Autowired private SoftDeletedUserTableHtsApiHandler softDeletedTablesHtsApiHandler;

  @Autowired private UserTablesMapper userTablesMapper;

  @Autowired private HtsEntityTypeValidator htsEntityTypeValidator;

  @Operation(
      summary = "Get User Table identified by databaseID and tableId.",
      description = "Returns a User House Table identified by databaseID and tableId.",
      tags = {"UserTable"})
  @ApiResponses(
      value = {
        @ApiResponse(responseCode = "200", description = "User Table GET: OK"),
        @ApiResponse(responseCode = "404", description = "User Table GET: TBL_DB_NOT_FOUND")
      })
  @GetMapping(
      value = HTS_TABLES_GENERAL_ENDPOINT,
      produces = {"application/json"})
  public ResponseEntity<EntityResponseBody<UserTable>> getUserTable(
      @RequestParam(value = "databaseId") String databaseId,
      @RequestParam(value = "tableId") String tableId) {

    com.linkedin.openhouse.common.api.spec.ApiResponse<EntityResponseBody<UserTable>> apiResponse =
        tableHtsApiHandler.getEntity(
            UserTableKey.builder().databaseId(databaseId).tableId(tableId).build());

    return new ResponseEntity<>(
        apiResponse.getResponseBody(), apiResponse.getHttpHeaders(), apiResponse.getHttpStatus());
  }

  @Operation(
      summary = "Search User Table by filter.",
      description =
          "Returns user table from house table that fulfills the predicate. "
              + "For examples, one could provide {databaseId: d1} in the map to query all tables from database d1.",
      tags = {"UserTable"})
  @ApiResponses(value = {@ApiResponse(responseCode = "200", description = "User Table GET: OK")})
  @GetMapping(
      value = HTS_TABLES_QUERY_ENDPOINT,
      produces = {"application/json"})
  public ResponseEntity<GetAllEntityResponseBody<UserTable>> getUserTables(
      @RequestParam Map<String, String> parameters) {
    com.linkedin.openhouse.common.api.spec.ApiResponse<GetAllEntityResponseBody<UserTable>>
        apiResponse = tableHtsApiHandler.getEntities(userTablesMapper.mapToUserTable(parameters));
    return new ResponseEntity<>(
        apiResponse.getResponseBody(), apiResponse.getHttpHeaders(), apiResponse.getHttpStatus());
  }

  @Operation(
      summary = "Search User Table by filter.",
      description =
          "Returns paginate user tables from house table that fulfills the predicate. "
              + "For examples, one could provide {databaseId: d1} in the map to query all tables from database d1.",
      tags = {"UserTable"})
  @ApiResponses(value = {@ApiResponse(responseCode = "200", description = "User Table GET: OK")})
  @GetMapping(
      value = HTS_TABLES_QUERY_ENDPOINT_V1,
      produces = {"application/json"})
  public ResponseEntity<GetAllEntityResponseBody<UserTable>> getPaginatedUserTables(
      @RequestParam Map<String, String> parameters,
      @RequestParam(required = false, defaultValue = "0") int page,
      @RequestParam(required = false, defaultValue = "50") int size,
      @RequestParam(required = false) String sortBy) {
    com.linkedin.openhouse.common.api.spec.ApiResponse<GetAllEntityResponseBody<UserTable>>
        apiResponse =
            tableHtsApiHandler.getEntities(
                userTablesMapper.mapToUserTable(parameters), page, size, sortBy);
    return new ResponseEntity<>(
        apiResponse.getResponseBody(), apiResponse.getHttpHeaders(), apiResponse.getHttpStatus());
  }

  @Operation(
      summary = "Get Soft Deleted User Tables",
      description =
          "Returns paginated soft deleted user tables given databaseId, and/or tableId, and/or purgeAfterMs. "
              + "If purgeAfterMs is provided, it will return all soft deleted tables that expire before the given timestamp. "
              + "Copies of hard-deleted tables (purgeAfterMs equal to deletedAtMs), which include versions a purge job has claimed, are not returned: they cannot be restored.",
      tags = {"UserTable"})
  @ApiResponses(
      value = {
        @ApiResponse(responseCode = "200", description = "User Table GET: OK"),
        @ApiResponse(responseCode = "400", description = "User Table GET: BAD_REQUEST"),
        @ApiResponse(responseCode = "404", description = "User Table GET: TBL_DB_NOT_FOUND")
      })
  @GetMapping(value = HTS_TABLES_QUERY_ENDPOINT_SOFT_DELETED)
  public ResponseEntity<GetAllEntityResponseBody<UserTable>> getSoftDeletedUserTables(
      @RequestParam String databaseId,
      @RequestParam(required = false) String tableId,
      @RequestParam(required = false) Long purgeAfterMs,
      @RequestParam(defaultValue = "0") int page,
      @RequestParam(defaultValue = "50") int size,
      @RequestParam(defaultValue = "databaseId") String sortBy) {
    UserTable searchByTable =
        UserTable.builder()
            .databaseId(databaseId)
            .tableId(tableId)
            .purgeAfterMs(purgeAfterMs)
            .build();
    com.linkedin.openhouse.common.api.spec.ApiResponse<GetAllEntityResponseBody<UserTable>>
        apiResponse = softDeletedTablesHtsApiHandler.getEntities(searchByTable, page, size, sortBy);
    return new ResponseEntity<>(
        apiResponse.getResponseBody(), apiResponse.getHttpHeaders(), apiResponse.getHttpStatus());
  }

  @Operation(
      summary = "Delete a User Table",
      description =
          "Delete a User House Table entry identified by databaseID and tableId. Table-scoped: a "
              + "view at the same key is reported as not found. Defaults softDelete to false",
      tags = {"UserTable"})
  @ApiResponses(
      value = {
        @ApiResponse(
            responseCode = "204",
            description = "User Table DELETE: NO_CONTENT",
            headers =
                @Header(
                    name = OpenHouseUserTableHtsApiHandler.DELETED_AT_MS_HEADER,
                    description =
                        "deletedAtMs of the soft-deleted copy. Absent if HTS kept no copy.",
                    schema = @Schema(type = "integer", format = "int64"))),
        @ApiResponse(responseCode = "400", description = "User Table DELETE: BAD_REQUEST"),
        @ApiResponse(responseCode = "404", description = "User Table DELETE: TBL_DB_NOT_FOUND"),
        @ApiResponse(
            responseCode = "409",
            description = "User Table DELETE: CONFLICT. The table changed during the delete.")
      })
  @DeleteMapping(value = HTS_TABLES_GENERAL_ENDPOINT)
  public ResponseEntity<Void> deleteTable(
      @RequestParam(value = "databaseId") String databaseId,
      @RequestParam(value = "tableId") String tableId) {
    com.linkedin.openhouse.common.api.spec.ApiResponse<Void> apiResponse;
    apiResponse =
        tableHtsApiHandler.deleteEntity(
            UserTableKey.builder().tableId(tableId).databaseId(databaseId).build(), false);
    return new ResponseEntity<>(
        apiResponse.getResponseBody(), apiResponse.getHttpHeaders(), apiResponse.getHttpStatus());
  }

  @Operation(
      summary = "Delete a User Table",
      description =
          "Delete a User House Table entry identified by databaseID and tableId. "
              + "Soft delete will remove the User House Table entry and store it in Soft Deleted User Table. with additional metadata deletedAtMs and "
              + "purgeAfterMs. Tables soft deleted will be configured with a TTL (purgeAfterMs) to be permanently deleted unless restored.",
      tags = {"UserTable"})
  @ApiResponses(
      value = {
        @ApiResponse(
            responseCode = "204",
            description = "User Table DELETE: NO_CONTENT",
            headers =
                @Header(
                    name = OpenHouseUserTableHtsApiHandler.DELETED_AT_MS_HEADER,
                    description =
                        "deletedAtMs of the soft-deleted copy. Absent if HTS kept no copy.",
                    schema = @Schema(type = "integer", format = "int64"))),
        @ApiResponse(responseCode = "400", description = "User Table DELETE: BAD_REQUEST"),
        @ApiResponse(responseCode = "404", description = "User Table DELETE: TBL_DB_NOT_FOUND"),
        @ApiResponse(
            responseCode = "409",
            description = "User Table DELETE: CONFLICT. The table changed during the delete.")
      })
  @DeleteMapping(value = HTS_TABLES_GENERAL_ENDPOINT_V1)
  public ResponseEntity<Void> deleteTable(
      @RequestParam(value = "databaseId") String databaseId,
      @RequestParam(value = "tableId") String tableId,
      @RequestParam(value = "isSoftDelete") boolean isSoftDelete) {
    com.linkedin.openhouse.common.api.spec.ApiResponse<Void> apiResponse;
    apiResponse =
        tableHtsApiHandler.deleteEntity(
            UserTableKey.builder().tableId(tableId).databaseId(databaseId).build(), isSoftDelete);
    return new ResponseEntity<>(
        apiResponse.getResponseBody(), apiResponse.getHttpHeaders(), apiResponse.getHttpStatus());
  }

  @Operation(
      summary = "Update a User Table",
      description =
          "Updates or creates a User House Table identified by databaseID and tableId. "
              + "If the table does not exist, it will be created. If the table exists, it will be updated.",
      tags = {"UserTable"})
  @ApiResponses(
      value = {
        @ApiResponse(responseCode = "200", description = "User Table PUT: UPDATED"),
        @ApiResponse(responseCode = "201", description = "User Table PUT: CREATED"),
        @ApiResponse(responseCode = "400", description = "User Table PUT: BAD_REQUEST"),
        @ApiResponse(responseCode = "404", description = "User Table PUT: DB_NOT_FOUND"),
        @ApiResponse(responseCode = "409", description = "User Table PUT: CONFLICT")
      })
  @PutMapping(
      value = HTS_TABLES_GENERAL_ENDPOINT,
      produces = {"application/json"},
      consumes = {"application/json"})
  public ResponseEntity<EntityResponseBody<UserTable>> putUserTable(
      @Parameter(
              description = "Request containing details of the User Table to be created/updated",
              required = true)
          @RequestBody
          CreateUpdateEntityRequestBody<UserTable> createUpdateTableRequestBody) {
    com.linkedin.openhouse.common.api.spec.ApiResponse<EntityResponseBody<UserTable>> apiResponse =
        tableHtsApiHandler.putEntity(
            htsEntityTypeValidator.normalize(
                createUpdateTableRequestBody.getEntity(), EntityType.TABLE));
    return new ResponseEntity<>(
        apiResponse.getResponseBody(), apiResponse.getHttpHeaders(), apiResponse.getHttpStatus());
  }

  @Operation(
      summary = "Rename a User Table",
      description =
          "Update an existing user table, identified by databaseID and tableId, to a new databaseID "
              + "and tableId. Table-scoped: a view at the source key is reported as not found.",
      tags = {"UserTable"})
  @ApiResponses(
      value = {
        @ApiResponse(responseCode = "204", description = "User Table PATCH: NO_CONTENT"),
        @ApiResponse(responseCode = "400", description = "User Table PATCH: BAD_REQUEST"),
        @ApiResponse(responseCode = "404", description = "User Table PATCH: TBL_DB_NOT_FOUND"),
        @ApiResponse(responseCode = "409", description = "User Table PATCH: CONFLICT")
      })
  @PatchMapping(value = HTS_TABLES_RENAME_ENDPOINT)
  public ResponseEntity<Void> renameTable(
      @RequestParam(value = "fromDatabaseId") String fromDatabaseId,
      @RequestParam(value = "fromTableId") String fromTableId,
      @RequestParam(value = "toDatabaseId") String toDatabaseId,
      @RequestParam(value = "toTableId") String toTableId,
      @RequestParam(value = "metadataLocation") String metadataLocation) {
    UserTable fromUserTable =
        UserTable.builder().databaseId(fromDatabaseId).tableId(fromTableId).build();
    UserTable toUserTable =
        UserTable.builder()
            .databaseId(toDatabaseId)
            .tableId(toTableId)
            .metadataLocation(metadataLocation)
            .build();
    com.linkedin.openhouse.common.api.spec.ApiResponse<Void> apiResponse =
        tableHtsApiHandler.renameEntity(fromUserTable, toUserTable);
    return new ResponseEntity<>(
        apiResponse.getResponseBody(), apiResponse.getHttpHeaders(), apiResponse.getHttpStatus());
  }

  @Operation(
      summary = "Get the entity identified by databaseID and tableId, whatever its type.",
      description =
          "Returns the House Table row occupying the given key, of either type, reporting which "
              + "type it is. Answers name occupancy for collision detection.",
      tags = {"UserTable"})
  @ApiResponses(
      value = {
        @ApiResponse(responseCode = "200", description = "Entity GET: OK"),
        @ApiResponse(responseCode = "400", description = "Entity GET: BAD_REQUEST"),
        @ApiResponse(responseCode = "404", description = "Entity GET: TBL_DB_NOT_FOUND"),
        @ApiResponse(responseCode = "500", description = "Entity GET: INTERNAL_SERVER_ERROR")
      })
  @GetMapping(
      value = HTS_ENTITIES_GENERAL_ENDPOINT,
      produces = {"application/json"})
  public ResponseEntity<EntityResponseBody<UserTable>> getEntity(
      @RequestParam(value = "databaseId") String databaseId,
      @RequestParam(value = "tableId") String tableId) {
    com.linkedin.openhouse.common.api.spec.ApiResponse<EntityResponseBody<UserTable>> apiResponse =
        tableHtsApiHandler.getNeutralEntity(
            UserTableKey.builder().databaseId(databaseId).tableId(tableId).build());
    return new ResponseEntity<>(
        apiResponse.getResponseBody(), apiResponse.getHttpHeaders(), apiResponse.getHttpStatus());
  }

  @Operation(
      summary = "Get User View identified by databaseID and tableId.",
      description = "Returns a User House Table view identified by databaseID and tableId.",
      tags = {"UserTable"})
  @ApiResponses(
      value = {
        @ApiResponse(responseCode = "200", description = "User View GET: OK"),
        @ApiResponse(responseCode = "400", description = "User View GET: BAD_REQUEST"),
        @ApiResponse(responseCode = "404", description = "User View GET: TBL_DB_NOT_FOUND"),
        @ApiResponse(responseCode = "500", description = "User View GET: INTERNAL_SERVER_ERROR")
      })
  @GetMapping(
      value = HTS_VIEWS_GENERAL_ENDPOINT,
      produces = {"application/json"})
  public ResponseEntity<EntityResponseBody<UserTable>> getUserView(
      @RequestParam(value = "databaseId") String databaseId,
      @RequestParam(value = "tableId") String tableId) {
    com.linkedin.openhouse.common.api.spec.ApiResponse<EntityResponseBody<UserTable>> apiResponse =
        tableHtsApiHandler.getViewEntity(
            UserTableKey.builder().databaseId(databaseId).tableId(tableId).build());
    return new ResponseEntity<>(
        apiResponse.getResponseBody(), apiResponse.getHttpHeaders(), apiResponse.getHttpStatus());
  }

  @Operation(
      summary = "Search User Views by filter.",
      description = "Returns paginated views from house table that fulfill the predicate.",
      tags = {"UserTable"})
  @ApiResponses(
      value = {
        @ApiResponse(responseCode = "200", description = "User View GET: OK"),
        @ApiResponse(responseCode = "400", description = "User View GET: BAD_REQUEST"),
        @ApiResponse(responseCode = "500", description = "User View GET: INTERNAL_SERVER_ERROR")
      })
  @GetMapping(
      value = HTS_VIEWS_QUERY_ENDPOINT_V1,
      produces = {"application/json"})
  public ResponseEntity<GetAllEntityResponseBody<UserTable>> getPaginatedUserViews(
      @RequestParam Map<String, String> parameters,
      @RequestParam(required = false, defaultValue = "0") int page,
      @RequestParam(required = false, defaultValue = "50") int size,
      @RequestParam(required = false) String sortBy) {
    com.linkedin.openhouse.common.api.spec.ApiResponse<GetAllEntityResponseBody<UserTable>>
        apiResponse =
            tableHtsApiHandler.getViewEntities(
                userTablesMapper.mapToUserTable(parameters), page, size, sortBy);
    return new ResponseEntity<>(
        apiResponse.getResponseBody(), apiResponse.getHttpHeaders(), apiResponse.getHttpStatus());
  }

  @Operation(
      summary = "Update a User View",
      description =
          "Updates or creates a User House Table view identified by databaseID and tableId. The "
              + "endpoint declares the type; a payload may agree with it or omit it, never override "
              + "it.",
      tags = {"UserTable"})
  @ApiResponses(
      value = {
        @ApiResponse(responseCode = "200", description = "User View PUT: UPDATED"),
        @ApiResponse(responseCode = "201", description = "User View PUT: CREATED"),
        @ApiResponse(responseCode = "400", description = "User View PUT: BAD_REQUEST"),
        @ApiResponse(responseCode = "409", description = "User View PUT: CONFLICT")
      })
  @PutMapping(
      value = HTS_VIEWS_GENERAL_ENDPOINT,
      produces = {"application/json"},
      consumes = {"application/json"})
  public ResponseEntity<EntityResponseBody<UserTable>> putUserView(
      @Parameter(
              description = "Request containing details of the User View to be created/updated",
              required = true)
          @RequestBody
          CreateUpdateEntityRequestBody<UserTable> createUpdateViewRequestBody) {
    com.linkedin.openhouse.common.api.spec.ApiResponse<EntityResponseBody<UserTable>> apiResponse =
        tableHtsApiHandler.putView(
            htsEntityTypeValidator.normalize(
                createUpdateViewRequestBody.getEntity(), EntityType.VIEW));
    return new ResponseEntity<>(
        apiResponse.getResponseBody(), apiResponse.getHttpHeaders(), apiResponse.getHttpStatus());
  }

  @Operation(
      summary = "Delete a User View",
      description =
          "Delete a User House Table view entry identified by databaseID and tableId. Views are "
              + "always hard deleted; there is no soft-deleted view store.",
      tags = {"UserTable"})
  @ApiResponses(
      value = {
        @ApiResponse(responseCode = "204", description = "User View DELETE: NO_CONTENT"),
        @ApiResponse(responseCode = "400", description = "User View DELETE: BAD_REQUEST"),
        @ApiResponse(responseCode = "404", description = "User View DELETE: TBL_DB_NOT_FOUND")
      })
  @DeleteMapping(value = HTS_VIEWS_GENERAL_ENDPOINT)
  public ResponseEntity<Void> deleteView(
      @RequestParam(value = "databaseId") String databaseId,
      @RequestParam(value = "tableId") String tableId) {
    com.linkedin.openhouse.common.api.spec.ApiResponse<Void> apiResponse =
        tableHtsApiHandler.deleteView(
            UserTableKey.builder().tableId(tableId).databaseId(databaseId).build());
    return new ResponseEntity<>(
        apiResponse.getResponseBody(), apiResponse.getHttpHeaders(), apiResponse.getHttpStatus());
  }

  @Operation(
      summary = "List expired Soft Deleted User Tables of all databases",
      description =
          "Returns expired soft deleted user tables of all databases in 'results'. The order is "
              + "purgeAfterMs, databaseId, tableId, and deletedAtMs. HTS sets the cutoff of the "
              + "scan on the first page: the earlier of expiredAsOfMs and the HTS clock minus a "
              + "safety margin (housetables.soft-delete.expired-list-safety-margin-ms, default 1 "
              + "hour). All pages of the scan use that cutoff. A purge job must claim each returned "
              + "table with PATCH /hts/tables/purge/claim before it deletes its files: a restore "
              + "that read the table before it expired can still take it until the claim. If more "
              + "results follow, the response has the "
              + OpenHouseSoftDeletedUserTableHtsApiHandler.NEXT_PAGE_TOKEN_HEADER
              + " header. To get the next page, send its value as pageToken. The token is opaque. "
              + "A response without the header is the last page.",
      tags = {"UserTable"})
  @ApiResponses(
      value = {
        @ApiResponse(
            responseCode = "200",
            description = "User Table GET: OK",
            headers =
                @Header(
                    name = OpenHouseSoftDeletedUserTableHtsApiHandler.NEXT_PAGE_TOKEN_HEADER,
                    description =
                        "The pageToken of the next page. Absent if this is the last page.",
                    schema = @Schema(type = "string"))),
        @ApiResponse(
            responseCode = "400",
            description =
                "User Table GET: BAD_REQUEST. Use a size from 1 to 1000, and send a pageToken only"
                    + " as a previous response returned it.")
      })
  @GetMapping(value = HTS_TABLES_QUERY_ENDPOINT_SOFT_DELETED_EXPIRED)
  public ResponseEntity<GetAllEntityResponseBody<UserTable>> getExpiredSoftDeletedUserTables(
      @RequestParam long expiredAsOfMs,
      @RequestParam(defaultValue = "100") int size,
      @RequestParam(required = false) String pageToken) {
    com.linkedin.openhouse.common.api.spec.ApiResponse<GetAllEntityResponseBody<UserTable>>
        apiResponse =
            softDeletedTablesHtsApiHandler.getExpiredEntities(expiredAsOfMs, size, pageToken);
    return new ResponseEntity<>(
        apiResponse.getResponseBody(), apiResponse.getHttpHeaders(), apiResponse.getHttpStatus());
  }

  @Operation(
      summary = "Restore a Soft Deleted User Table",
      description =
          "Restores an existing soft-deleted User House Table identified by databaseID, tableId, and deletedAtMs. "
              + " Will fail if the table's databaseId and tableId is currently in use.",
      tags = {"UserTable"})
  @ApiResponses(
      value = {
        @ApiResponse(responseCode = "204", description = "User Table PUT: NO_CONTENT"),
        @ApiResponse(responseCode = "400", description = "User Table PUT: BAD_REQUEST"),
        @ApiResponse(responseCode = "404", description = "User Table PUT: TBL_DB_NOT_FOUND"),
        @ApiResponse(responseCode = "409", description = "User Table PUT: CONFLICT")
      })
  @PutMapping(value = HTS_TABLES_RESTORE_ENDPOINT)
  public ResponseEntity<EntityResponseBody<UserTable>> restoreUserTable(
      @RequestParam(value = "databaseId") String databaseId,
      @RequestParam(value = "tableId") String tableId,
      @RequestParam(value = "deletedAtMs") long deletedAtMs) {
    com.linkedin.openhouse.common.api.spec.ApiResponse<EntityResponseBody<UserTable>> apiResponse;
    apiResponse =
        softDeletedTablesHtsApiHandler.restoreEntity(
            SoftDeletedUserTableKey.builder()
                .databaseId(databaseId)
                .tableId(tableId)
                .deletedAtMs(deletedAtMs)
                .build());
    return new ResponseEntity<>(
        apiResponse.getResponseBody(), apiResponse.getHttpHeaders(), apiResponse.getHttpStatus());
  }

  @Operation(
      summary = "Purge Soft Deleted User Tables older than purgeAfterMs",
      description =
          "Permanently deletes existing Soft Deleted User Tables older than purgeAfterMs that match "
              + "databaseId and tableId. If purgeAfterMs is not provided, it will delete all soft deleted tables for the given table id. "
              + "It keeps the copies of hard deletes (purgeAfterMs equal to deletedAtMs), because it does not clean their files. "
              + "Use DELETE /hts/tables/purge/version for them.",
      tags = {"UserTable"})
  @ApiResponses(
      value = {
        @ApiResponse(responseCode = "204", description = "User Table PUT: NO_CONTENT"),
        @ApiResponse(responseCode = "400", description = "User Table PUT: BAD_REQUEST"),
        @ApiResponse(responseCode = "404", description = "User Table PUT: TBL_DB_NOT_FOUND")
      })
  @DeleteMapping(value = HTS_TABLES_PURGE_ENDPOINT)
  public ResponseEntity<Void> purgeSoftDeletedUserTables(
      @RequestParam(value = "databaseId") String databaseId,
      @RequestParam(value = "tableId") String tableId,
      @RequestParam(value = "purgeAfterMs", required = false) Long purgeAfterMs) {
    com.linkedin.openhouse.common.api.spec.ApiResponse<Void> apiResponse;
    apiResponse = softDeletedTablesHtsApiHandler.deleteEntities(databaseId, tableId, purgeAfterMs);
    return new ResponseEntity<>(
        apiResponse.getResponseBody(), apiResponse.getHttpHeaders(), apiResponse.getHttpStatus());
  }

  @Operation(
      summary = "Claim one expired Soft Deleted User Table version for a purge",
      description =
          "Claims the Soft Deleted User Table version identified by databaseId, tableId, and "
              + "deletedAtMs for a purge job, only if the version has expired (purgeAfterMs <= now). "
              + "The claim sets purgeAfterMs to deletedAtMs, so no restore can take the version, "
              + "and DELETE /hts/tables/purge keeps it. A claim of a claimed version succeeds. A "
              + "purge job must claim a version before it deletes its files, and then call DELETE "
              + "/hts/tables/purge/version.",
      tags = {"UserTable"})
  @ApiResponses(
      value = {
        @ApiResponse(responseCode = "204", description = "User Table PURGE CLAIM: NO_CONTENT"),
        @ApiResponse(responseCode = "400", description = "User Table PURGE CLAIM: BAD_REQUEST"),
        @ApiResponse(
            responseCode = "404",
            description = "User Table PURGE CLAIM: the version does not exist"),
        @ApiResponse(
            responseCode = "422",
            description = "User Table PURGE CLAIM: the version has not expired")
      })
  @PatchMapping(value = HTS_TABLES_PURGE_CLAIM_ENDPOINT)
  public ResponseEntity<Void> claimSoftDeletedUserTableVersionForPurge(
      @RequestParam(value = "databaseId") String databaseId,
      @RequestParam(value = "tableId") String tableId,
      @RequestParam(value = "deletedAtMs") long deletedAtMs) {
    com.linkedin.openhouse.common.api.spec.ApiResponse<Void> apiResponse =
        softDeletedTablesHtsApiHandler.claimEntityForPurge(
            SoftDeletedUserTableKey.builder()
                .databaseId(databaseId)
                .tableId(tableId)
                .deletedAtMs(deletedAtMs)
                .build());
    return new ResponseEntity<>(
        apiResponse.getResponseBody(), apiResponse.getHttpHeaders(), apiResponse.getHttpStatus());
  }

  @Operation(
      summary = "Purge one expired Soft Deleted User Table version",
      description =
          "Permanently deletes the Soft Deleted User Table version identified by databaseId, tableId, and "
              + "deletedAtMs, only if the version has expired (purgeAfterMs <= now). A version that has not "
              + "expired is kept because it can still be restored. A purge job calls this after it "
              + "claims the version with PATCH /hts/tables/purge/claim and deletes its files.",
      tags = {"UserTable"})
  @ApiResponses(
      value = {
        @ApiResponse(responseCode = "204", description = "User Table PURGE VERSION: NO_CONTENT"),
        @ApiResponse(responseCode = "400", description = "User Table PURGE VERSION: BAD_REQUEST"),
        @ApiResponse(
            responseCode = "404",
            description = "User Table PURGE VERSION: the version does not exist"),
        @ApiResponse(
            responseCode = "422",
            description = "User Table PURGE VERSION: the version has not expired")
      })
  @DeleteMapping(value = HTS_TABLES_PURGE_VERSION_ENDPOINT)
  public ResponseEntity<Void> purgeSoftDeletedUserTableVersion(
      @RequestParam(value = "databaseId") String databaseId,
      @RequestParam(value = "tableId") String tableId,
      @RequestParam(value = "deletedAtMs") long deletedAtMs) {
    com.linkedin.openhouse.common.api.spec.ApiResponse<Void> apiResponse =
        softDeletedTablesHtsApiHandler.deleteEntity(
            SoftDeletedUserTableKey.builder()
                .databaseId(databaseId)
                .tableId(tableId)
                .deletedAtMs(deletedAtMs)
                .build());
    return new ResponseEntity<>(
        apiResponse.getResponseBody(), apiResponse.getHttpHeaders(), apiResponse.getHttpStatus());
  }
}
