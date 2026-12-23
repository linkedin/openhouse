package com.linkedin.openhouse.tables.services;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

import com.linkedin.openhouse.common.exception.AlreadyExistsException;
import com.linkedin.openhouse.common.exception.EntityConcurrentModificationException;
import com.linkedin.openhouse.common.exception.HistoricPartitionColumnRemovedException;
import com.linkedin.openhouse.common.exception.InvalidSchemaEvolutionException;
import com.linkedin.openhouse.common.exception.LockConflictException;
import com.linkedin.openhouse.common.exception.NoSuchUserTableException;
import com.linkedin.openhouse.common.exception.OpenHouseCommitStateUnknownException;
import com.linkedin.openhouse.common.exception.RequestValidationFailureException;
import com.linkedin.openhouse.common.exception.TableCountLimitExceededException;
import com.linkedin.openhouse.common.exception.UnsupportedClientOperationException;
import com.linkedin.openhouse.tables.api.spec.v0.request.CreateUpdateLockRequestBody;
import com.linkedin.openhouse.tables.api.spec.v0.request.components.LockReason;
import com.linkedin.openhouse.tables.api.spec.v0.request.components.LockState;
import com.linkedin.openhouse.tables.api.spec.v0.request.components.Policies;
import com.linkedin.openhouse.tables.authorization.Privileges;
import com.linkedin.openhouse.tables.common.TableType;
import com.linkedin.openhouse.tables.model.TableDto;
import com.linkedin.openhouse.tables.repository.OpenHouseInternalRepository;
import com.linkedin.openhouse.tables.utils.AuthorizationUtils;
import java.util.Optional;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.springframework.security.access.AccessDeniedException;

class TablesLockServiceTest {
  private static final String OWNER = "system-only-service";
  private TablesServiceImpl service;
  private TableDto table;

  @BeforeEach
  void setUp()
      throws AlreadyExistsException, HistoricPartitionColumnRemovedException,
          InvalidSchemaEvolutionException, RequestValidationFailureException,
          TableCountLimitExceededException, UnsupportedClientOperationException {
    service = new TablesServiceImpl();
    service.openHouseInternalRepository = mock(OpenHouseInternalRepository.class);
    service.authorizationUtils = mock(AuthorizationUtils.class);
    table =
        TableDto.builder()
            .databaseId("db")
            .tableId("table")
            .tableUri("db.table")
            .tableLocation("metadata-v1")
            .tableUUID("original-uuid")
            .creationTime(123L)
            .tableType(TableType.PRIMARY_TABLE)
            .build();
    when(service.openHouseInternalRepository.findById(any()))
        .thenAnswer(invocation -> Optional.of(table));
    when(service.openHouseInternalRepository.save(any()))
        .thenAnswer(invocation -> invocation.getArgument(0));
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void unlockRequiresLockAdminBeforeMutation(boolean reasonTargeted)
      throws AlreadyExistsException, HistoricPartitionColumnRemovedException,
          InvalidSchemaEvolutionException, OpenHouseCommitStateUnknownException,
          RequestValidationFailureException, TableCountLimitExceededException,
          UnsupportedClientOperationException {
    withLock(
        reasonTargeted
            ? systemOnlyLock()
            : LockState.builder().locked(true).reason(LockReason.LEGACY).build());
    doThrow(new AccessDeniedException("denied"))
        .when(service.authorizationUtils)
        .checkLockTablePrivilege(table, OWNER, Privileges.LOCK_ADMIN);
    assertThrows(
        AccessDeniedException.class,
        () -> {
          if (reasonTargeted) {
            service.deleteLock("db", "table", LockReason.SYSTEM_ONLY, OWNER);
          } else {
            service.deleteLock("db", "table", OWNER);
          }
        });
    verify(service.authorizationUtils).checkLockTablePrivilege(table, OWNER, Privileges.LOCK_ADMIN);
    verifyNoMoreInteractions(service.authorizationUtils);
    verify(service.openHouseInternalRepository, never()).save(any());
  }

  @Test
  void systemOnlyUsesExistingLockAuthorizationAndMetadataVersion()
      throws AlreadyExistsException, EntityConcurrentModificationException,
          HistoricPartitionColumnRemovedException, InvalidSchemaEvolutionException,
          LockConflictException, NoSuchUserTableException, OpenHouseCommitStateUnknownException,
          RequestValidationFailureException, TableCountLimitExceededException,
          UnsupportedClientOperationException {
    service.createLock("db", "table", systemOnlyRequest(), OWNER);
    TableDto saved = savedTable();
    assertEquals(LockReason.SYSTEM_ONLY, saved.getPolicies().getLockState().getReason());
    assertEquals("metadata-v1", saved.getTableVersion());
    assertFalse(saved.isConditionalLock());
    verify(service.authorizationUtils).checkLockTablePrivilege(table, OWNER, Privileges.LOCK_ADMIN);
    verifyNoMoreInteractions(service.authorizationUtils);
  }

  @ParameterizedTest
  @CsvSource({"original-uuid,", ",123", "original-uuid,123"})
  void conditionalLockUsesTheCheckedMetadataVersion(String uuid, Long created)
      throws AlreadyExistsException, EntityConcurrentModificationException,
          HistoricPartitionColumnRemovedException, InvalidSchemaEvolutionException,
          LockConflictException, NoSuchUserTableException, OpenHouseCommitStateUnknownException,
          RequestValidationFailureException, TableCountLimitExceededException,
          UnsupportedClientOperationException {
    service.createLock("db", "table", conditionalRequest(uuid, created), OWNER);
    TableDto saved = savedTable();
    assertEquals("metadata-v1", saved.getTableVersion());
    assertTrue(saved.isConditionalLock());
  }

  @ParameterizedTest
  @CsvSource({"replacement-uuid,123", "original-uuid,124", "replacement-uuid,", ",124"})
  void conditionalLockRejectsChangedIdentityBeforeIdempotentSuccess(String uuid, Long created)
      throws AlreadyExistsException, HistoricPartitionColumnRemovedException,
          InvalidSchemaEvolutionException, RequestValidationFailureException,
          TableCountLimitExceededException, UnsupportedClientOperationException {
    withLock(systemOnlyLock());
    assertThrows(
        EntityConcurrentModificationException.class,
        () -> service.createLock("db", "table", conditionalRequest(uuid, created), OWNER));
    verify(service.openHouseInternalRepository, never()).save(any());
  }

  @ParameterizedTest
  @CsvSource({"replacement,124", "' ',0"})
  void conditionalLockChecksAuthorizationBeforeIdentity(String uuid, Long created)
      throws AlreadyExistsException, HistoricPartitionColumnRemovedException,
          InvalidSchemaEvolutionException, RequestValidationFailureException,
          TableCountLimitExceededException, UnsupportedClientOperationException {
    withLock(systemOnlyLock());
    doThrow(new AccessDeniedException("denied"))
        .when(service.authorizationUtils)
        .checkLockTablePrivilege(table, OWNER, Privileges.LOCK_ADMIN);
    assertThrows(
        AccessDeniedException.class,
        () -> service.createLock("db", "table", conditionalRequest(uuid, created), OWNER));
    verify(service.openHouseInternalRepository, never()).save(any());
  }

  @ParameterizedTest
  @CsvSource({"' ',", ",0", "original-uuid,-1"})
  void invalidLockPreconditionsCannotBecomeAnUnconditionalLock(String uuid, Long created)
      throws AlreadyExistsException, HistoricPartitionColumnRemovedException,
          InvalidSchemaEvolutionException, RequestValidationFailureException,
          TableCountLimitExceededException, UnsupportedClientOperationException {
    assertThrows(
        RequestValidationFailureException.class,
        () -> service.createLock("db", "table", conditionalRequest(uuid, created), OWNER));
    verify(service.openHouseInternalRepository, never()).save(any());
  }

  @Test
  void matchingSystemOnlyCreationIsIdempotent()
      throws AlreadyExistsException, EntityConcurrentModificationException,
          HistoricPartitionColumnRemovedException, InvalidSchemaEvolutionException,
          LockConflictException, NoSuchUserTableException, OpenHouseCommitStateUnknownException,
          RequestValidationFailureException, TableCountLimitExceededException,
          UnsupportedClientOperationException {
    withLock(systemOnlyLock());
    service.createLock("db", "table", systemOnlyRequest(), OWNER);
    verify(service.authorizationUtils).checkLockTablePrivilege(table, OWNER, Privileges.LOCK_ADMIN);
    verify(service.openHouseInternalRepository, never()).save(any());
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void activeLockReasonsCannotReplaceEachOther(boolean existingSystemOnly)
      throws AlreadyExistsException, HistoricPartitionColumnRemovedException,
          InvalidSchemaEvolutionException, RequestValidationFailureException,
          TableCountLimitExceededException, UnsupportedClientOperationException {
    withLock(
        existingSystemOnly
            ? systemOnlyLock()
            : LockState.builder().locked(true).reason(null).build());
    CreateUpdateLockRequestBody request =
        existingSystemOnly ? legacyRequest() : systemOnlyRequest();
    LockConflictException exception =
        assertThrows(
            LockConflictException.class, () -> service.createLock("db", "table", request, OWNER));
    assertEquals(
        existingSystemOnly
            ? "Table db.table already has a SYSTEM_ONLY lock."
            : "Table db.table already has a LEGACY lock.",
        exception.getMessage());
    verify(service.openHouseInternalRepository, never()).save(any());
  }

  @Test
  void legacyStillUpdatesLegacy()
      throws AlreadyExistsException, EntityConcurrentModificationException,
          HistoricPartitionColumnRemovedException, InvalidSchemaEvolutionException,
          LockConflictException, NoSuchUserTableException, OpenHouseCommitStateUnknownException,
          RequestValidationFailureException, TableCountLimitExceededException,
          UnsupportedClientOperationException {
    withLock(LockState.builder().locked(true).reason(null).build());
    service.createLock("db", "table", legacyRequest(), OWNER);
    LockState lock = savedTable().getPolicies().getLockState();
    assertEquals("updated legacy", lock.getMessage());
    assertEquals(LockReason.LEGACY, lock.getReason());
  }

  @Test
  void legacyDeleteRefusesSystemOnly()
      throws AlreadyExistsException, HistoricPartitionColumnRemovedException,
          InvalidSchemaEvolutionException, RequestValidationFailureException,
          TableCountLimitExceededException, UnsupportedClientOperationException {
    withLock(LockState.builder().locked(true).reason(LockReason.SYSTEM_ONLY).build());
    LockConflictException exception =
        assertThrows(LockConflictException.class, () -> service.deleteLock("db", "table", OWNER));
    assertEquals(
        "Table db.table has a SYSTEM_ONLY lock. Remove it with reason SYSTEM_ONLY.",
        exception.getMessage());
    verify(service.openHouseInternalRepository, never()).save(any());
  }

  @Test
  void legacyDeleteStillRemovesNullReasonLock()
      throws AlreadyExistsException, EntityConcurrentModificationException,
          HistoricPartitionColumnRemovedException, InvalidSchemaEvolutionException,
          LockConflictException, NoSuchUserTableException, OpenHouseCommitStateUnknownException,
          RequestValidationFailureException, TableCountLimitExceededException,
          UnsupportedClientOperationException {
    withLock(LockState.builder().locked(true).reason(null).build());
    service.deleteLock("db", "table", OWNER);
    assertNull(savedTable().getPolicies().getLockState());
  }

  @Test
  void lockAdministrationStillRequiresLockAdmin()
      throws AlreadyExistsException, HistoricPartitionColumnRemovedException,
          InvalidSchemaEvolutionException, RequestValidationFailureException,
          TableCountLimitExceededException, UnsupportedClientOperationException {
    doThrow(new AccessDeniedException("denied"))
        .when(service.authorizationUtils)
        .checkLockTablePrivilege(table, OWNER, Privileges.LOCK_ADMIN);
    assertThrows(
        AccessDeniedException.class,
        () -> service.createLock("db", "table", systemOnlyRequest(), OWNER));
    verify(service.openHouseInternalRepository, never()).save(any());
  }

  @Test
  void missingTableStillReturnsNotFound() {
    when(service.openHouseInternalRepository.findById(any())).thenReturn(Optional.empty());
    assertThrows(
        NoSuchUserTableException.class,
        () -> service.deleteLock("db", "table", LockReason.SYSTEM_ONLY, OWNER));
  }

  @Test
  void reasonTargetedUnlockRejectsMismatchedReason()
      throws AlreadyExistsException, HistoricPartitionColumnRemovedException,
          InvalidSchemaEvolutionException, RequestValidationFailureException,
          TableCountLimitExceededException, UnsupportedClientOperationException {
    withLock(systemOnlyLock());
    LockConflictException exception =
        assertThrows(
            LockConflictException.class,
            () -> service.deleteLock("db", "table", LockReason.LEGACY, OWNER));
    assertEquals("Table db.table has a SYSTEM_ONLY lock, not LEGACY.", exception.getMessage());
    verify(service.openHouseInternalRepository, never()).save(any());
  }

  @Test
  void reasonTargetedUnlockIsANoOpWhenInactive()
      throws AlreadyExistsException, EntityConcurrentModificationException,
          HistoricPartitionColumnRemovedException, InvalidSchemaEvolutionException,
          LockConflictException, NoSuchUserTableException, OpenHouseCommitStateUnknownException,
          RequestValidationFailureException, TableCountLimitExceededException,
          UnsupportedClientOperationException {
    withLock(LockState.builder().locked(false).reason(LockReason.SYSTEM_ONLY).build());
    service.deleteLock("db", "table", LockReason.SYSTEM_ONLY, OWNER);
    verify(service.openHouseInternalRepository, never()).save(any());
  }

  @Test
  void reasonTargetedUnlockUsesExistingAuthorizationAndMetadataVersion()
      throws AlreadyExistsException, EntityConcurrentModificationException,
          HistoricPartitionColumnRemovedException, InvalidSchemaEvolutionException,
          LockConflictException, NoSuchUserTableException, OpenHouseCommitStateUnknownException,
          RequestValidationFailureException, TableCountLimitExceededException,
          UnsupportedClientOperationException {
    withLock(systemOnlyLock());
    service.deleteLock("db", "table", LockReason.SYSTEM_ONLY, "another-admin");
    TableDto saved = savedTable();
    assertNull(saved.getPolicies().getLockState());
    assertEquals(table.getTableLocation(), saved.getTableVersion());
    verify(service.authorizationUtils)
        .checkLockTablePrivilege(table, "another-admin", Privileges.LOCK_ADMIN);
    verifyNoMoreInteractions(service.authorizationUtils);
  }

  @Test
  void reasonTargetedUnlockChecksAuthorizationBeforeReason()
      throws AlreadyExistsException, HistoricPartitionColumnRemovedException,
          InvalidSchemaEvolutionException, RequestValidationFailureException,
          TableCountLimitExceededException, UnsupportedClientOperationException {
    withLock(systemOnlyLock());
    doThrow(new AccessDeniedException("denied"))
        .when(service.authorizationUtils)
        .checkLockTablePrivilege(table, OWNER, Privileges.LOCK_ADMIN);
    assertThrows(
        AccessDeniedException.class,
        () -> service.deleteLock("db", "table", LockReason.LEGACY, OWNER));
    verify(service.authorizationUtils).checkLockTablePrivilege(table, OWNER, Privileges.LOCK_ADMIN);
    verifyNoMoreInteractions(service.authorizationUtils);
    verify(service.openHouseInternalRepository, never()).save(any());
  }

  @Test
  void reasonTargetedUnlockStillRefusesReplicas()
      throws AlreadyExistsException, HistoricPartitionColumnRemovedException,
          InvalidSchemaEvolutionException, RequestValidationFailureException,
          TableCountLimitExceededException, UnsupportedClientOperationException {
    withLock(systemOnlyLock());
    table = table.toBuilder().tableType(TableType.REPLICA_TABLE).build();
    assertThrows(
        UnsupportedOperationException.class,
        () -> service.deleteLock("db", "table", LockReason.SYSTEM_ONLY, OWNER));
    verify(service.openHouseInternalRepository, never()).save(any());
  }

  private CreateUpdateLockRequestBody systemOnlyRequest() {
    return CreateUpdateLockRequestBody.builder()
        .locked(true)
        .reason(LockReason.SYSTEM_ONLY)
        .message("updated message")
        .creationTime(456L)
        .expirationInDays(3)
        .build();
  }

  private CreateUpdateLockRequestBody conditionalRequest(String uuid, Long creationTime) {
    return CreateUpdateLockRequestBody.builder()
        .locked(true)
        .reason(LockReason.SYSTEM_ONLY)
        .expectedTableUUID(uuid)
        .expectedCreationTime(creationTime)
        .build();
  }

  private CreateUpdateLockRequestBody legacyRequest() {
    return CreateUpdateLockRequestBody.builder().locked(true).message("updated legacy").build();
  }

  private LockState systemOnlyLock() {
    return LockState.builder()
        .locked(true)
        .reason(LockReason.SYSTEM_ONLY)
        .message("original message")
        .creationTime(123L)
        .build();
  }

  private void withLock(LockState lock) {
    table = table.toBuilder().policies(Policies.builder().lockState(lock).build()).build();
  }

  private TableDto savedTable()
      throws AlreadyExistsException, HistoricPartitionColumnRemovedException,
          InvalidSchemaEvolutionException, RequestValidationFailureException,
          TableCountLimitExceededException, UnsupportedClientOperationException {
    ArgumentCaptor<TableDto> captor = ArgumentCaptor.forClass(TableDto.class);
    verify(service.openHouseInternalRepository).save(captor.capture());
    return captor.getValue();
  }
}
