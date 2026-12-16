package com.linkedin.openhouse.housetables.api.handler;

import com.linkedin.openhouse.common.api.spec.ApiResponse;
import com.linkedin.openhouse.common.exception.NoSuchSoftDeletedUserTableException;
import com.linkedin.openhouse.common.exception.RequestValidationFailureException;
import com.linkedin.openhouse.common.exception.UnprocessableEntityException;
import com.linkedin.openhouse.housetables.api.spec.model.SoftDeletedUserTableKey;
import com.linkedin.openhouse.housetables.api.spec.model.UserTable;
import com.linkedin.openhouse.housetables.api.spec.model.UserTableKey;
import com.linkedin.openhouse.housetables.api.spec.response.EntityResponseBody;
import com.linkedin.openhouse.housetables.api.spec.response.GetAllEntityResponseBody;
import com.linkedin.openhouse.housetables.api.validator.HouseTablesApiValidator;
import com.linkedin.openhouse.housetables.dto.mapper.UserTablesMapper;
import com.linkedin.openhouse.housetables.services.UserTablesService;
import com.linkedin.openhouse.housetables.services.model.ExpiredTableCursor;
import com.linkedin.openhouse.housetables.services.model.PurgeResult;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;

@Component
public class OpenHouseSoftDeletedUserTableHtsApiHandler
    implements SoftDeletedUserTableHtsApiHandler {

  static final int MAX_EXPIRED_PAGE_SIZE = 1000;

  @Autowired private HouseTablesApiValidator<UserTableKey, UserTable> userTablesHtsApiValidator;

  @Autowired private UserTablesService userTableService;

  @Autowired private UserTablesMapper userTablesMapper;

  @Override
  public ApiResponse<EntityResponseBody<UserTable>> getEntity(
      SoftDeletedUserTableKey userTableKey) {
    throw new UnsupportedOperationException("Get soft deleted user table is unsupported");
  }

  @Override
  public ApiResponse<GetAllEntityResponseBody<UserTable>> getEntities(UserTable userTable) {
    throw new UnsupportedOperationException(
        "Get soft deleted table by userTable is unsupported, use the paginated version instead.");
  }

  @Override
  public ApiResponse<GetAllEntityResponseBody<UserTable>> getEntities(
      UserTable userTable, int page, int size, String sortBy) {
    userTablesHtsApiValidator.validateGetEntities(userTable);
    return ApiResponse.<GetAllEntityResponseBody<UserTable>>builder()
        .httpStatus(HttpStatus.OK)
        .responseBody(
            GetAllEntityResponseBody.<UserTable>builder()
                .pageResults(
                    userTableService
                        .getAllSoftDeletedTables(userTable, page, size, sortBy)
                        .map(userTableDto -> userTablesMapper.toUserTable(userTableDto)))
                .build())
        .build();
  }

  @Override
  public ApiResponse<GetAllEntityResponseBody<UserTable>> getExpiredEntities(
      long expiredAsOfMs,
      int size,
      Long afterPurgeAfterMs,
      String afterDatabaseId,
      String afterTableId,
      Long afterDeletedAtMs) {
    List<String> validationFailures = new ArrayList<>();
    if (size <= 0 || size > MAX_EXPIRED_PAGE_SIZE) {
      validationFailures.add(
          String.format(
              "size : provided %s, must be between 1 and %s", size, MAX_EXPIRED_PAGE_SIZE));
    }
    long cursorValues =
        Stream.of(afterPurgeAfterMs, afterDatabaseId, afterTableId, afterDeletedAtMs)
            .filter(Objects::nonNull)
            .count();
    if (cursorValues != 0 && cursorValues != 4) {
      validationFailures.add(
          "afterPurgeAfterMs, afterDatabaseId, afterTableId, and afterDeletedAtMs must be given"
              + " together");
    }
    if (!validationFailures.isEmpty()) {
      throw new RequestValidationFailureException(validationFailures);
    }
    Optional<ExpiredTableCursor> cursor =
        cursorValues == 0
            ? Optional.empty()
            : Optional.of(
                ExpiredTableCursor.builder()
                    .purgeAfterMs(afterPurgeAfterMs)
                    .databaseId(afterDatabaseId)
                    .tableId(afterTableId)
                    .deletedAtMs(afterDeletedAtMs)
                    .build());
    return ApiResponse.<GetAllEntityResponseBody<UserTable>>builder()
        .httpStatus(HttpStatus.OK)
        .responseBody(
            GetAllEntityResponseBody.<UserTable>builder()
                .results(
                    userTableService.getExpiredSoftDeletedTables(expiredAsOfMs, size, cursor)
                        .stream()
                        .map(userTablesMapper::toUserTable)
                        .collect(Collectors.toList()))
                .build())
        .build();
  }

  @Override
  public ApiResponse<Void> deleteEntity(SoftDeletedUserTableKey softDeletedUserTableKey) {
    userTablesHtsApiValidator.validateDeleteEntity(
        UserTableKey.builder()
            .databaseId(softDeletedUserTableKey.getDatabaseId())
            .tableId(softDeletedUserTableKey.getTableId())
            .build());
    String databaseId = softDeletedUserTableKey.getDatabaseId();
    String tableId = softDeletedUserTableKey.getTableId();
    long deletedAtMs = softDeletedUserTableKey.getDeletedAtMs();
    PurgeResult result =
        userTableService.purgeSoftDeletedUserTable(databaseId, tableId, deletedAtMs);
    switch (result) {
      case DELETED:
        return ApiResponse.<Void>builder().httpStatus(HttpStatus.NO_CONTENT).build();
      case NOT_FOUND:
        throw new NoSuchSoftDeletedUserTableException(databaseId, tableId, deletedAtMs);
      case NOT_EXPIRED:
        throw new UnprocessableEntityException(
            String.format(
                "Soft deleted user table %s.%s with deletedAtMs %d has not expired and cannot be"
                    + " purged",
                databaseId, tableId, deletedAtMs));
      default:
        throw new IllegalStateException("Unknown purge result: " + result);
    }
  }

  @Override
  public ApiResponse<Void> deleteEntities(String databaseId, String tableId, Long purgeAfterMs) {
    userTablesHtsApiValidator.validateDeleteEntity(
        UserTableKey.builder().databaseId(databaseId).tableId(tableId).build());
    userTableService.purgeSoftDeletedUserTables(databaseId, tableId, purgeAfterMs);
    return ApiResponse.<Void>builder().httpStatus(HttpStatus.NO_CONTENT).build();
  }

  @Override
  public ApiResponse<EntityResponseBody<UserTable>> putEntity(UserTable userTable) {
    throw new UnsupportedOperationException("Put soft deleted user table is unsupported");
  }

  @Override
  public ApiResponse<Void> renameEntity(UserTable fromUserTable, UserTable toUserTable) {
    throw new UnsupportedOperationException("Rename soft deleted user table is unsupported");
  }

  @Override
  public ApiResponse<EntityResponseBody<UserTable>> restoreEntity(
      SoftDeletedUserTableKey softDeletedUserTable) {
    UserTableKey userTableKey =
        UserTableKey.builder()
            .databaseId(softDeletedUserTable.getDatabaseId())
            .tableId(softDeletedUserTable.getTableId())
            .build();
    userTablesHtsApiValidator.validateGetEntity(userTableKey);

    return ApiResponse.<EntityResponseBody<UserTable>>builder()
        .httpStatus(HttpStatus.OK)
        .responseBody(
            EntityResponseBody.<UserTable>builder()
                .entity(
                    userTablesMapper.toUserTable(
                        userTableService.restoreUserTable(
                            softDeletedUserTable.getDatabaseId(),
                            softDeletedUserTable.getTableId(),
                            softDeletedUserTable.getDeletedAtMs())))
                .build())
        .build();
  }
}
