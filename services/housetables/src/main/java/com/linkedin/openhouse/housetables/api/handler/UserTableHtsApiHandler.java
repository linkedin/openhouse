package com.linkedin.openhouse.housetables.api.handler;

import com.linkedin.openhouse.common.api.spec.ApiResponse;
import com.linkedin.openhouse.common.exception.AlreadyExistsException;
import com.linkedin.openhouse.common.exception.EntityConcurrentModificationException;
import com.linkedin.openhouse.common.exception.NoSuchUserTableException;
import com.linkedin.openhouse.common.exception.RequestValidationFailureException;
import com.linkedin.openhouse.housetables.api.spec.model.UserTable;
import com.linkedin.openhouse.housetables.api.spec.model.UserTableKey;
import com.linkedin.openhouse.housetables.api.spec.response.EntityResponseBody;
import com.linkedin.openhouse.housetables.api.spec.response.GetAllEntityResponseBody;

/**
 * Invocation of generic type {@link HouseTablesApiHandler} using {@link UserTable} as the entity
 * type. Type is selected by which method is called, never by an argument: an unqualified "entity"
 * denotes a table, view-scoped operations say so in their name, and {@link #getNeutralEntity} is
 * the one operation spanning both.
 *
 * <p>Query transport stops here. A query-shaped {@link UserTable} is validated and converted into
 * an owned service query value by the implementation, so the service never receives one.
 */
public interface UserTableHtsApiHandler extends HouseTablesApiHandler<UserTableKey, UserTable> {

  /** The soft-delete flag is table-only; views cannot be soft-deleted by design. */
  ApiResponse<Void> deleteEntity(UserTableKey key, boolean isSoftDelete)
      throws EntityConcurrentModificationException, NoSuchUserTableException,
          RequestValidationFailureException;

  /** Reads whatever occupies the key, of either type, for collision detection. */
  ApiResponse<EntityResponseBody<UserTable>> getNeutralEntity(UserTableKey key)
      throws RequestValidationFailureException;

  ApiResponse<EntityResponseBody<UserTable>> getViewEntity(UserTableKey key)
      throws RequestValidationFailureException;

  ApiResponse<GetAllEntityResponseBody<UserTable>> getViewEntities(
      UserTable userView, int page, int size, String sortBy)
      throws RequestValidationFailureException;

  ApiResponse<EntityResponseBody<UserTable>> putView(UserTable userView)
      throws AlreadyExistsException, EntityConcurrentModificationException,
          RequestValidationFailureException;

  ApiResponse<Void> deleteView(UserTableKey key) throws RequestValidationFailureException;

  /** Views are not renameable, so there is deliberately no {@code renameView}. */
  @Override
  ApiResponse<Void> renameEntity(UserTable fromEntity, UserTable toEntity)
      throws AlreadyExistsException, NoSuchUserTableException, RequestValidationFailureException;
}
