package com.linkedin.openhouse.tables.services;

import static com.linkedin.openhouse.common.utils.PageableUtil.createPageable;

import com.linkedin.openhouse.common.api.spec.TableUri;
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
import com.linkedin.openhouse.internal.catalog.model.SoftDeletedTableDto;
import com.linkedin.openhouse.internal.catalog.model.SoftDeletedTablePrimaryKey;
import com.linkedin.openhouse.tables.api.spec.v0.request.CreateUpdateLockRequestBody;
import com.linkedin.openhouse.tables.api.spec.v0.request.CreateUpdateTableRequestBody;
import com.linkedin.openhouse.tables.api.spec.v0.request.UpdateAclPoliciesRequestBody;
import com.linkedin.openhouse.tables.api.spec.v0.request.components.LockReason;
import com.linkedin.openhouse.tables.api.spec.v0.request.components.LockState;
import com.linkedin.openhouse.tables.api.spec.v0.request.components.Policies;
import com.linkedin.openhouse.tables.api.spec.v0.response.components.AclPolicy;
import com.linkedin.openhouse.tables.authorization.AuthorizationHandler;
import com.linkedin.openhouse.tables.authorization.Privileges;
import com.linkedin.openhouse.tables.common.TableType;
import com.linkedin.openhouse.tables.dto.mapper.TablesMapper;
import com.linkedin.openhouse.tables.model.TableDto;
import com.linkedin.openhouse.tables.model.TableDtoPrimaryKey;
import com.linkedin.openhouse.tables.readbridge.ClientCapabilityGate;
import com.linkedin.openhouse.tables.readbridge.ColumnDefaultException;
import com.linkedin.openhouse.tables.readbridge.ReadBridgeStripProtection;
import com.linkedin.openhouse.tables.repository.OpenHouseInternalRepository;
import com.linkedin.openhouse.tables.utils.AuthorizationUtils;
import com.linkedin.openhouse.tables.utils.TableUUIDGenerator;
import io.opentelemetry.instrumentation.annotations.WithSpan;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.apache.iceberg.exceptions.BadRequestException;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.exceptions.CommitStateUnknownException;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.util.Pair;
import org.springframework.stereotype.Component;

/** Table operations backed by the internal catalog. */
@Component
public class TablesServiceImpl implements TablesService {

  @Autowired OpenHouseInternalRepository openHouseInternalRepository;

  @Autowired TablesMapper tablesMapper;

  @Autowired AuthorizationUtils authorizationUtils;

  @Autowired AuthorizationHandler authorizationHandler;

  @Autowired TableUUIDGenerator tableUUIDGenerator;

  @Autowired ReadBridgeStripProtection readBridgeStripProtection;

  @Autowired ClientCapabilityGate clientCapabilityGate;

  /**
   * Lookup a table by databaseId and tableId in OpenHouse's Internal Catalog.
   *
   * @param databaseId
   * @param tableId
   * @return Table DTO object.
   * @throws NoSuchUserTableException if table is not found.
   */
  @Override
  public TableDto getTable(String databaseId, String tableId, String actingPrincipal)
      throws ClientCapabilityMissingException, NoSuchUserTableException,
          RequestValidationFailureException, SystemOnlyLockAccessDeniedException {
    TableDto tableDto =
        openHouseInternalRepository
            .findById(TableDtoPrimaryKey.builder().databaseId(databaseId).tableId(tableId).build())
            .orElseThrow(() -> new NoSuchUserTableException(databaseId, tableId));
    // Restricts reading table to users with lock admin Privileges
    if (LockPolicyValidator.isLegacyLocked(tableDto)) {
      authorizationUtils.checkLockTablePrivilege(tableDto, actingPrincipal, Privileges.LOCK_ADMIN);
    }
    authorizationUtils.checkTablePrivilege(
        tableDto, actingPrincipal, Privileges.GET_TABLE_METADATA);
    authorizationUtils.checkSystemOnlyLockAccess(tableDto, actingPrincipal);
    clientCapabilityGate.checkLoad(tableDto);
    return tableDto;
  }

  /**
   * Lightweight HTS lookup (no metadata.json parse / HDFS read) to determine existence.
   *
   * @param databaseId
   * @param tableId
   * @return
   */
  @Override
  public boolean tableExists(String databaseId, String tableId) {
    return openHouseInternalRepository
        .findTableRefById(
            TableDtoPrimaryKey.builder().databaseId(databaseId).tableId(tableId).build())
        .isPresent();
  }

  @Override
  public List<TableDto> searchTables(String databaseId) {
    return openHouseInternalRepository.searchTables(databaseId);
  }

  @Override
  public Page<TableDto> searchTables(
      String databaseId,
      int page,
      int size,
      String sortBy,
      List<String> fields,
      String actingPrincipal) {
    if (fields != null && !fields.isEmpty()) {
      authorizationUtils.checkDatabasePrivilege(
          databaseId, actingPrincipal, Privileges.GET_TABLE_METADATA);
    }
    Pageable pageable = createPageable(page, size, sortBy, null);
    return openHouseInternalRepository.searchTables(databaseId, pageable, fields);
  }

  @WithSpan("TablesService.putTable")
  @Override
  public Pair<TableDto, Boolean> putTable(
      CreateUpdateTableRequestBody createUpdateTableRequestBody,
      String tableCreatorUpdater,
      Boolean failOnExist)
      throws AlreadyExistsException, ClientCapabilityMissingException,
          EntityConcurrentModificationException, HistoricPartitionColumnRemovedException,
          InvalidSchemaEvolutionException, OpenHouseCommitStateUnknownException,
          RequestValidationFailureException, TableCountLimitExceededException,
          UnsupportedClientOperationException {
    String databaseId = createUpdateTableRequestBody.getDatabaseId();
    String tableId = createUpdateTableRequestBody.getTableId();

    Optional<TableDto> tableDto =
        openHouseInternalRepository.findById(
            TableDtoPrimaryKey.builder().databaseId(databaseId).tableId(tableId).build());

    // Special case handling
    if (tableDto.isPresent() && createUpdateTableRequestBody.isStageReplace()) {
      authorizationUtils.checkTableWritePathPrivileges(
          tableDto.get(), tableCreatorUpdater, Privileges.UPDATE_TABLE_METADATA);
      authorizationUtils.checkSystemOnlyLockAccess(tableDto.get(), tableCreatorUpdater);
    } else if (tableDto.isPresent()) {
      if (failOnExist) {
        throw new AlreadyExistsException("Table", String.format("%s.%s", databaseId, tableId));
      }
      if (tableDto.get().isStageCreate()) {
        throw new IllegalStateException(
            String.format("Staged Table %s.%s was illegally persisted", databaseId, tableId));
      }
      checkIfLockPoliciesUpdated(tableDto.get(), createUpdateTableRequestBody);
      if (LockPolicyValidator.isLegacyLocked(tableDto.get())) {
        throw new UnsupportedClientOperationException(
            UnsupportedClientOperationException.Operation.LOCKED_TABLE_OPERATION,
            String.format(
                "Table %s.%s is in locked state and cannot be updated.", databaseId, tableId));
      }
      authorizationUtils.checkTableWritePathPrivileges(
          tableDto.get(), tableCreatorUpdater, Privileges.UPDATE_TABLE_METADATA);
      authorizationUtils.checkSystemOnlyLockAccess(tableDto.get(), tableCreatorUpdater);

      // An optimization to avoid persisting unchanged TableDto into HouseTable.
      if (!updateNeeded(tableDto.get(), createUpdateTableRequestBody)) {
        return Pair.of(tableDto.get(), /*creation didn't occur*/ false);
      }
    } else {
      // Check if table creator has the privilege to create a table in this DB.
      authorizationUtils.checkDatabasePrivilege(
          databaseId, tableCreatorUpdater, Privileges.CREATE_TABLE);
    }
    clientCapabilityGate.checkWrite(
        databaseId, tableId, tableDto, createUpdateTableRequestBody.getTableProperties());

    // FIXME: save method redundantly issue existence check after findById is called above
    TableDto baseTableDto =
        tableDto.isPresent()
            ? tableDto.get()
            : TableDto.builder()
                .tableUri(
                    TableUri.builder()
                        .tableId(tableId)
                        .databaseId(databaseId)
                        .clusterId(createUpdateTableRequestBody.getClusterId())
                        .build()
                        .toString())
                .tableUUID(tableUUIDGenerator.generateUUID(createUpdateTableRequestBody).toString())
                .tableCreator(tableCreatorUpdater)
                .build();
    TableDto tableDtoToSave = tablesMapper.toTableDto(baseTableDto, createUpdateTableRequestBody);
    tableDtoToSave = LockPolicyValidator.prepare(tableDto.orElse(null), tableDtoToSave);
    try {
      tableDtoToSave = readBridgeStripProtection.prepare(tableDtoToSave);
    } catch (ColumnDefaultException e) {
      throw new UnsupportedClientOperationException(
          UnsupportedClientOperationException.Operation.COLUMN_DEFAULT, e.getMessage(), e);
    }
    return saveTableDto(tableDtoToSave, tableDto);
  }

  private Pair<TableDto, Boolean> saveTableDto(TableDto tableDtoToSave, Optional<TableDto> tableDto)
      throws AlreadyExistsException, EntityConcurrentModificationException,
          HistoricPartitionColumnRemovedException, InvalidSchemaEvolutionException,
          OpenHouseCommitStateUnknownException, RequestValidationFailureException,
          TableCountLimitExceededException, UnsupportedClientOperationException {
    try {
      return Pair.of(openHouseInternalRepository.save(tableDtoToSave), !tableDto.isPresent());
    } catch (BadRequestException e) {
      throw new RequestValidationFailureException(e.getMessage(), e);
    } catch (CommitFailedException ce) {
      throw new EntityConcurrentModificationException(
          tableDtoToSave.getTableUri(),
          String.format(
              "databaseId : %s, tableId : %s, version: %s %s",
              tableDtoToSave.getDatabaseId(),
              tableDtoToSave.getTableId(),
              tableDtoToSave.getTableVersion(),
              "The requested table has been modified/created by other processes."),
          ce);
    } catch (CommitStateUnknownException commitStateUnknownException) {
      throw new OpenHouseCommitStateUnknownException(
          tableDtoToSave.getTableUri(),
          String.format(
              "databaseId : %s, tableId : %s, version: %s %s",
              tableDtoToSave.getDatabaseId(),
              tableDtoToSave.getTableId(),
              tableDtoToSave.getTableVersion(),
              "Commit regarding to the requested table is not acknowledged."),
          commitStateUnknownException);
    }
  }

  private void checkIfLockPoliciesUpdated(
      TableDto tableDto, CreateUpdateTableRequestBody requestBody) {
    if (requestBody.getPolicies() != null
        && requestBody.getPolicies().getLockState() != null
        && requestBody.getPolicies().getLockState().isLocked()
            != tableDto.getPolicies().getLockState().isLocked()) {
      throw new IllegalArgumentException(
          String.format(
              "Lock state cannot be updated for Table %s.%s",
              tableDto.getDatabaseId(), tableDto.getTableId()));
    }
  }

  /** Return true if update is needed. */
  private boolean updateNeeded(TableDto existingTableDto, CreateUpdateTableRequestBody requestBody)
      throws RequestValidationFailureException {
    return !tablesMapper.toTableDto(existingTableDto, requestBody).equals(existingTableDto);
  }

  @Override
  public void deleteTable(String databaseId, String tableId, String actingPrincipal)
      throws NoSuchUserTableException {
    TableDtoPrimaryKey tableDtoPrimaryKey =
        TableDtoPrimaryKey.builder().databaseId(databaseId).tableId(tableId).build();

    // Table-ref lookup (no metadata.json parse) is enough here — drop only needs identifiers +
    // tableUUID for the ACL check. Lets us drop tables whose metadata.json is corrupted.
    TableDto tableDto =
        openHouseInternalRepository
            .findTableRefById(tableDtoPrimaryKey)
            .orElseThrow(() -> new NoSuchUserTableException(databaseId, tableId));

    authorizationUtils.checkTableDropPrivilege(tableDto, actingPrincipal, Privileges.DELETE_TABLE);

    openHouseInternalRepository.deleteById(tableDtoPrimaryKey, actingPrincipal);
  }

  @Override
  public void renameTable(
      String fromDatabaseId,
      String fromTableId,
      String toDatabaseId,
      String toTableId,
      String tableCreatorUpdater)
      throws AlreadyExistsException, NoSuchUserTableException, RequestValidationFailureException,
          UnsupportedClientOperationException {
    Optional<TableDto> existingTableDto =
        openHouseInternalRepository.findById(
            TableDtoPrimaryKey.builder().databaseId(fromDatabaseId).tableId(fromTableId).build());

    if (!existingTableDto.isPresent()) {
      throw new NoSuchUserTableException(fromDatabaseId, fromTableId);
    }

    Optional<TableDto> targetedTableDto =
        openHouseInternalRepository.findById(
            TableDtoPrimaryKey.builder().databaseId(toDatabaseId).tableId(toTableId).build());
    if (targetedTableDto.isPresent()) {
      throw new AlreadyExistsException("Table", targetedTableDto.get().getTableUri());
    }

    if (LockPolicyValidator.isLegacyLocked(existingTableDto.get())) {
      throw new UnsupportedClientOperationException(
          UnsupportedClientOperationException.Operation.LOCKED_TABLE_OPERATION,
          String.format(
              "Table %s.%s is in locked state and cannot be renamed.",
              fromDatabaseId, fromTableId));
    }
    // Rename involves both modifying an existing table and creating a new one
    authorizationUtils.checkDatabasePrivilege(
        fromDatabaseId, tableCreatorUpdater, Privileges.CREATE_TABLE);
    authorizationUtils.checkTableWritePathPrivileges(
        existingTableDto.get(), tableCreatorUpdater, Privileges.UPDATE_TABLE_METADATA);
    authorizationUtils.checkSystemOnlyLockAccess(existingTableDto.get(), tableCreatorUpdater);

    openHouseInternalRepository.rename(
        TableDtoPrimaryKey.builder().databaseId(fromDatabaseId).tableId(fromTableId).build(),
        TableDtoPrimaryKey.builder().databaseId(toDatabaseId).tableId(toTableId).build());
  }

  @Override
  public void updateAclPolicies(
      String databaseId,
      String tableId,
      UpdateAclPoliciesRequestBody updateAclPoliciesRequestBody,
      String actingPrincipal)
      throws NoSuchUserTableException, UnsupportedClientOperationException {
    TableDto tableDto = getTableOrThrow(databaseId, tableId);
    authorizationUtils.checkTablePrivilege(tableDto, actingPrincipal, Privileges.UPDATE_ACL);

    String role = updateAclPoliciesRequestBody.getRole();
    String granteePrincipal = updateAclPoliciesRequestBody.getPrincipal();
    Long expirationEpochTimeSeconds = updateAclPoliciesRequestBody.getExpirationEpochTimeSeconds();
    Map<String, String> properties = updateAclPoliciesRequestBody.getProperties();

    switch (updateAclPoliciesRequestBody.getOperation()) {
      case GRANT:
        if (!isTableSharingEnabled(tableDto)) {
          throw new UnsupportedClientOperationException(
              UnsupportedClientOperationException.Operation.GRANT_ON_UNSHARED_TABLES,
              String.format("%s.%s is not a shared table", databaseId, tableId));
        }
        if (isTableLocked(tableDto)) {
          throw new UnsupportedClientOperationException(
              UnsupportedClientOperationException.Operation.GRANT_ON_LOCKED_TABLES,
              String.format(
                  "%s.%s is in locked state and grants are not allowed for sharing",
                  databaseId, tableId));
        }
        authorizationHandler.grantRole(
            role,
            granteePrincipal,
            expirationEpochTimeSeconds,
            properties,
            tableDto,
            actingPrincipal);
        break;
      case REVOKE:
        authorizationHandler.revokeRole(role, granteePrincipal, tableDto, actingPrincipal);
        break;
      default:
        throw new UnsupportedOperationException("Only GRANT and REVOKE are supported");
    }
  }

  @Override
  public List<AclPolicy> getAclPolicies(String databaseId, String tableId, String actingPrincipal)
      throws NoSuchUserTableException {
    TableDto tableDto = getTableOrThrow(databaseId, tableId);
    return authorizationHandler.listAclPolicies(tableDto);
  }

  @Override
  public List<AclPolicy> getAclPolicies(
      String databaseId, String tableId, String actingPrincipal, String userPrincipal)
      throws NoSuchUserTableException {
    TableDto tableDto = getTableOrThrow(databaseId, tableId);
    return authorizationHandler.listAclPolicies(tableDto, userPrincipal);
  }

  /**
   * Creates lock on a table if lock on table is not already set.
   *
   * @param databaseId
   * @param tableId
   * @param createUpdateLockRequestBody
   * @param tableCreatorUpdater
   */
  @Override
  public void createLock(
      String databaseId,
      String tableId,
      CreateUpdateLockRequestBody createUpdateLockRequestBody,
      String tableCreatorUpdater)
      throws AlreadyExistsException, EntityConcurrentModificationException,
          HistoricPartitionColumnRemovedException, InvalidSchemaEvolutionException,
          LockConflictException, NoSuchUserTableException, OpenHouseCommitStateUnknownException,
          RequestValidationFailureException, TableCountLimitExceededException,
          UnsupportedClientOperationException {
    TableDto tableDto =
        openHouseInternalRepository
            .findById(TableDtoPrimaryKey.builder().databaseId(databaseId).tableId(tableId).build())
            .orElseThrow(() -> new NoSuchUserTableException(databaseId, tableId));
    checkReplicaTable(tableDto);
    authorizationUtils.checkLockTablePrivilege(
        tableDto, tableCreatorUpdater, Privileges.LOCK_ADMIN);
    boolean conditional =
        createUpdateLockRequestBody.getExpectedTableUUID() != null
            || createUpdateLockRequestBody.getExpectedCreationTime() != null;
    if (conditional) {
      checkLockPreconditions(tableDto, createUpdateLockRequestBody);
    }
    // lock state from incoming request
    LockState lockState =
        LockState.builder()
            .locked(createUpdateLockRequestBody.isLocked())
            .message(createUpdateLockRequestBody.getMessage())
            .reason(createUpdateLockRequestBody.getReason())
            .expirationInDays(createUpdateLockRequestBody.getExpirationInDays())
            .creationTime(createUpdateLockRequestBody.getCreationTime())
            .build();
    if (createUpdateLockRequestBody.isLocked()) {
      if (isTableLocked(tableDto)) {
        boolean systemOnly = createUpdateLockRequestBody.getReason() == LockReason.SYSTEM_ONLY;
        LockReason existingReason = tableDto.getPolicies().getLockState().getReason();
        if ((systemOnly || existingReason == LockReason.SYSTEM_ONLY)
            && existingReason != createUpdateLockRequestBody.getReason()) {
          throw lockConflict(tableDto, "already has a %s lock.", existingReason);
        }
        if (systemOnly) {
          // A matching SYSTEM_ONLY lock already exists; retries must not replace it.
          return;
        }
      }
      Policies policies = tableDto.getPolicies();
      Policies policiesToSave;
      if (policies != null) {
        policiesToSave = tableDto.getPolicies().toBuilder().lockState(lockState).build();
      } else {
        policiesToSave = Policies.builder().lockState(lockState).build();
      }
      TableDto tableDtoToSave =
          tableDto
              .toBuilder()
              .policies(policiesToSave)
              .conditionalLock(conditional)
              .tableVersion(tableDto.getTableLocation())
              .build();
      saveTableDto(tableDtoToSave, Optional.of(tableDto));
    }
  }

  private static void checkLockPreconditions(TableDto table, CreateUpdateLockRequestBody request)
      throws EntityConcurrentModificationException, RequestValidationFailureException {
    String expectedUUID = request.getExpectedTableUUID();
    Long expectedCreationTime = request.getExpectedCreationTime();
    if (expectedCreationTime != null && expectedCreationTime <= 0) {
      throw new RequestValidationFailureException(
          "expectedCreationTime must be positive when supplied");
    }
    if (expectedUUID != null && expectedUUID.trim().isEmpty()) {
      throw new RequestValidationFailureException(
          "expectedTableUUID must not be blank when supplied");
    }
    if ((expectedUUID != null && !expectedUUID.equals(table.getTableUUID()))
        || (expectedCreationTime != null
            && expectedCreationTime.longValue() != table.getCreationTime())) {
      throw new EntityConcurrentModificationException(
          table.getTableUri(),
          new CommitFailedException(
              "Table identity changed before lock; read fresh table evidence"));
    }
  }

  /**
   * Remove a LEGACY lock by setting the lockState policy to null. Reasoned locks require the
   * reason-targeted overload.
   *
   * @param databaseId
   * @param tableId
   * @param actingPrincipal
   */
  @Override
  public void deleteLock(String databaseId, String tableId, String actingPrincipal)
      throws AlreadyExistsException, EntityConcurrentModificationException,
          HistoricPartitionColumnRemovedException, InvalidSchemaEvolutionException,
          LockConflictException, NoSuchUserTableException, OpenHouseCommitStateUnknownException,
          RequestValidationFailureException, TableCountLimitExceededException,
          UnsupportedClientOperationException {
    TableDto tableDto =
        openHouseInternalRepository
            .findById(TableDtoPrimaryKey.builder().databaseId(databaseId).tableId(tableId).build())
            .orElseThrow(() -> new NoSuchUserTableException(databaseId, tableId));
    checkReplicaTable(tableDto);
    authorizationUtils.checkLockTablePrivilege(tableDto, actingPrincipal, Privileges.LOCK_ADMIN);
    if (isTableLocked(tableDto)) {
      LockReason existingReason = tableDto.getPolicies().getLockState().getReason();
      if (existingReason != LockReason.LEGACY) {
        throw lockConflict(
            tableDto, "has a %1$s lock. Remove it with reason %1$s.", existingReason);
      }
    }
    removeLock(tableDto);
  }

  private void removeLock(TableDto tableDto)
      throws AlreadyExistsException, EntityConcurrentModificationException,
          HistoricPartitionColumnRemovedException, InvalidSchemaEvolutionException,
          OpenHouseCommitStateUnknownException, RequestValidationFailureException,
          TableCountLimitExceededException, UnsupportedClientOperationException {
    Policies policies = tableDto.getPolicies();
    if (policies != null && policies.getLockState() != null && policies.getLockState().isLocked()) {
      Policies policiesToSave;
      // set lockState policy to null
      policiesToSave = tableDto.getPolicies().toBuilder().lockState(null).build();
      TableDto tableDtoToSave =
          tableDto
              .toBuilder()
              .policies(policiesToSave)
              .tableVersion(tableDto.getTableLocation())
              .build();
      saveTableDto(tableDtoToSave, Optional.of(tableDto));
    }
  }

  /**
   * Remove an active lock only when its reason matches, using existing lock authorization.
   *
   * @param databaseId
   * @param tableId
   * @param reason expected lock reason
   * @param actingPrincipal authenticated caller requiring LOCK_ADMIN permission
   */
  @Override
  public void deleteLock(
      String databaseId, String tableId, LockReason reason, String actingPrincipal)
      throws AlreadyExistsException, EntityConcurrentModificationException,
          HistoricPartitionColumnRemovedException, InvalidSchemaEvolutionException,
          LockConflictException, NoSuchUserTableException, OpenHouseCommitStateUnknownException,
          RequestValidationFailureException, TableCountLimitExceededException,
          UnsupportedClientOperationException {
    TableDto tableDto =
        openHouseInternalRepository
            .findById(TableDtoPrimaryKey.builder().databaseId(databaseId).tableId(tableId).build())
            .orElseThrow(() -> new NoSuchUserTableException(databaseId, tableId));
    checkReplicaTable(tableDto);
    authorizationUtils.checkLockTablePrivilege(tableDto, actingPrincipal, Privileges.LOCK_ADMIN);
    if (!isTableLocked(tableDto)) {
      return;
    }
    LockState lock = tableDto.getPolicies().getLockState();
    if (lock.getReason() != reason) {
      throw lockConflict(tableDto, "has a %s lock, not %s.", lock.getReason(), reason);
    }
    removeLock(tableDto);
  }

  private static LockConflictException lockConflict(
      TableDto tableDto, String format, Object... args) {
    return new LockConflictException(
        String.format(
            "Table %s.%s %s",
            tableDto.getDatabaseId(), tableDto.getTableId(), String.format(format, args)));
  }

  @Override
  public Page<SoftDeletedTableDto> searchSoftDeletedTables(
      String databaseId, String tableId, int page, int size, String sortBy) {
    Pageable pageable = createPageable(page, size, sortBy, null);
    return openHouseInternalRepository.searchSoftDeletedTables(databaseId, tableId, pageable);
  }

  @Override
  public void purgeSoftDeletedTables(
      String databaseId, String tableId, long purgeAfterMs, String actingPrincipal) {
    authorizationUtils.checkDatabasePrivilege(databaseId, actingPrincipal, Privileges.DELETE_TABLE);
    openHouseInternalRepository.purgeSoftDeletedTableById(
        TableDtoPrimaryKey.builder().databaseId(databaseId).tableId(tableId).build(), purgeAfterMs);
  }

  @Override
  public void restoreTable(
      String databaseId, String tableId, long deletedAtMs, String actingPrincipal)
      throws AlreadyExistsException, TableCountLimitExceededException {
    // TODO: Validation should be at the table owner level when this is self serve through SQL
    authorizationUtils.checkDatabasePrivilege(databaseId, actingPrincipal, Privileges.CREATE_TABLE);
    openHouseInternalRepository.restoreTable(
        SoftDeletedTablePrimaryKey.builder()
            .databaseId(databaseId)
            .tableId(tableId)
            .deletedAtMs(deletedAtMs)
            .build());
  }

  /** Whether sharing has been enabled for the table denoted by tableDto. */
  private boolean isTableSharingEnabled(TableDto tableDto) {
    return (tableDto.getPolicies() != null && tableDto.getPolicies().isSharingEnabled());
  }

  /**
   * Gets entity (TableDto) representing a table if exists. Else throws NoSuchUserTableException.
   *
   * @param databaseId
   * @param tableId
   * @return TableDto
   */
  private TableDto getTableOrThrow(String databaseId, String tableId)
      throws NoSuchUserTableException {
    TableDtoPrimaryKey tableDtoPrimaryKey =
        TableDtoPrimaryKey.builder().databaseId(databaseId).tableId(tableId).build();

    Optional<TableDto> tableDto = openHouseInternalRepository.findById(tableDtoPrimaryKey);
    if (!tableDto.isPresent()) {
      throw new NoSuchUserTableException(databaseId, tableId);
    }
    return tableDto.get();
  }

  /**
   * Throw Exception if tableType is Replica table
   *
   * @param tableDto
   */
  private void checkReplicaTable(TableDto tableDto) {
    if (TableType.REPLICA_TABLE.equals(tableDto.getTableType())) {
      String errMsg =
          String.format(
              "Lock/UnLock Operation on Replica table %s.%s is not permitted. TableType: %s",
              tableDto.getDatabaseId(), tableDto.getTableId(), tableDto.getTableType());
      throw new UnsupportedOperationException(errMsg);
    }
  }

  /** Check if table has lock policy defined */
  private static boolean isTableLocked(TableDto tableDto) {
    return tableDto.getPolicies() != null
        && tableDto.getPolicies().getLockState() != null
        && tableDto.getPolicies().getLockState().isLocked();
  }
}
