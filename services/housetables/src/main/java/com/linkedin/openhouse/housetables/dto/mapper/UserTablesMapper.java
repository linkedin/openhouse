package com.linkedin.openhouse.housetables.dto.mapper;

import static com.linkedin.openhouse.common.api.validator.ValidatorConstants.ENTITY_TYPE_ERROR_MSG;

import com.linkedin.openhouse.common.exception.EntityConcurrentModificationException;
import com.linkedin.openhouse.common.exception.RequestValidationFailureException;
import com.linkedin.openhouse.housetables.api.spec.model.UserTable;
import com.linkedin.openhouse.housetables.api.spec.model.UserTableKey;
import com.linkedin.openhouse.housetables.api.spec.response.EntityResponseBody;
import com.linkedin.openhouse.housetables.dto.model.UserTableDto;
import com.linkedin.openhouse.housetables.model.EntityType;
import com.linkedin.openhouse.housetables.model.SoftDeletedUserTableRow;
import com.linkedin.openhouse.housetables.model.UserTableRow;
import com.linkedin.openhouse.housetables.model.UserTableRowPrimaryKey;
import com.linkedin.openhouse.hts.catalog.model.usertable.UserTableIcebergRow;
import com.linkedin.openhouse.hts.catalog.model.usertable.UserTableIcebergRowPrimaryKey;
import java.util.Map;
import java.util.Optional;
import org.mapstruct.Context;
import org.mapstruct.Mapper;
import org.mapstruct.Mapping;

/**
 * Mapper class to transform between {@link
 * com.linkedin.openhouse.housetables.dto.model.UserTableDto} and Data Model objects.
 *
 * <p>Each endpoints of House table services will injects their own mapper to create isolation
 * between each other.
 */
@Mapper(
    componentModel = "spring",
    imports = {EntityType.class},
    uses = {UserTableVersionMapper.class})
public interface UserTablesMapper {

  String DEFAULT_STORAGE = "hdfs";

  /**
   * From a source {@link UserTable}, prepare a {@link UserTableRow} object which is compliant with
   * the storage {@link
   * com.linkedin.openhouse.housetables.repository.impl.iceberg.UserTableHtsRepository},
   * particularly wrt its {@link Long} version requirements.
   *
   * <p>Also sets the default storageType as "hdfs" if not present.
   *
   * @param userTable userTable source to be mapped
   * @param existingUserTableRow if not present, set "version" as 1. If present, set "version" as
   *     the last saved version as long as: existingUserTableRow's metadata location and userTable's
   *     version match.
   * @return Destination House Table Data Model for storing Table Metadata.
   */
  @Mapping(target = "version", source = "userTable", qualifiedByName = "toVersion")
  @Mapping(target = "storageType", source = "userTable.storageType", defaultValue = DEFAULT_STORAGE)
  @Mapping(target = "creationTime", source = "userTable.creationTime")
  UserTableRow toUserTableRow(
      UserTable userTable, @Context Optional<UserTableRow> existingUserTableRow)
      throws EntityConcurrentModificationException, RequestValidationFailureException;

  /**
   * From a source Table Metadata from House Table, prepare a User Table DTO object.
   *
   * @param userTableRow Source Data Model object for User Table Metadata in House Table.
   * @return Destination User Table DTO to be forwarded to the controller.
   */
  @Mapping(target = "tableVersion", source = "metadataLocation")
  UserTableDto toUserTableDto(UserTableRow userTableRow);

  /**
   * From a source DTO object {@link UserTableDto}, prepare {@link UserTable} as part of recipe to
   * construct {@link EntityResponseBody}
   *
   * @param userTableDto
   * @return
   */
  UserTable toUserTable(UserTableDto userTableDto);

  /**
   * From a source {@link UserTable} object, prepare a {@link UserTableDto}.
   *
   * @param userTable
   * @return
   */
  UserTableDto fromUserTable(UserTable userTable) throws RequestValidationFailureException;

  /**
   * From a source {@link UserTable} object prepare a {@link UserTableRowPrimaryKey} from
   * corresponding fields. Note that {@link UserTableKey} is a different POJO as {@link
   * UserTableRowPrimaryKey}, in which the latter deals with repository layer.
   *
   * @param userTable
   * @return
   */
  UserTableRowPrimaryKey fromUserTableToRowKey(UserTable userTable);

  /** Mapping a Properties Map to {@link UserTable} */
  UserTable mapToUserTable(Map<String, String> properties);

  /** Map a {@link UserTableRow} to its Primary Key */
  UserTableRowPrimaryKey fromUserTableRowToRowKey(UserTableRow userTableRow);

  /** Map a {@link UserTableRow} to a {@link UserTableIcebergRow} */
  UserTableIcebergRow toUserTableIcebergRow(UserTableRow userTableRow);

  /** Map a {@link UserTableRowPrimaryKey} to a {@link UserTableIcebergRowPrimaryKey} */
  UserTableIcebergRowPrimaryKey toUserTableIcebergRowPrimaryKey(
      UserTableRowPrimaryKey userTableRowPrimaryKey);

  /** Map a {@link UserTableIcebergRow} to a {@link UserTableRow} */
  UserTableRow toUserTableRow(UserTableIcebergRow userTableIcebergRow);

  /** Restores as TABLE: the soft-deleted store has no discriminator, and views never enter it. */
  @Mapping(target = "entityType", expression = "java(EntityType.TABLE)")
  UserTableRow toUserTableRow(SoftDeletedUserTableRow softDeletedUserTableRow);

  /**
   * The single {@code String -> EntityType} hop, picked up implicitly wherever the transport model
   * meets an HTS-internal one. Bean Validation on {@link UserTable} rejects an unrecognized
   * spelling before any mapping runs; this keeps a caller that bypasses it on the client-error path
   * instead of letting {@link Enum#valueOf} escape as a server error.
   */
  default EntityType toEntityType(String entityType) throws RequestValidationFailureException {
    try {
      return EntityType.fromName(entityType);
    } catch (IllegalArgumentException e) {
      throw new RequestValidationFailureException(
          String.format("entityType provided: %s, %s", entityType, ENTITY_TYPE_ERROR_MSG), e);
    }
  }

  /** The reverse hop, kept explicit so the wire text stays the constant name. */
  default String fromEntityType(EntityType entityType) {
    return entityType == null ? null : entityType.name();
  }
}
