package com.linkedin.openhouse.tables.e2e.h2;

import static com.linkedin.openhouse.common.api.validator.ValidatorConstants.*;
import static com.linkedin.openhouse.tables.model.TableModelConstants.*;
import static org.apache.iceberg.types.Types.NestedField.*;

import com.linkedin.openhouse.cluster.storage.StorageManager;
import com.linkedin.openhouse.cluster.storage.selector.StorageSelector;
import com.linkedin.openhouse.common.exception.AlreadyExistsException;
import com.linkedin.openhouse.common.exception.CommitRejectedException;
import com.linkedin.openhouse.common.exception.HistoricPartitionColumnRemovedException;
import com.linkedin.openhouse.common.exception.InvalidSchemaEvolutionException;
import com.linkedin.openhouse.common.exception.RequestValidationFailureException;
import com.linkedin.openhouse.common.exception.TableCountLimitExceededException;
import com.linkedin.openhouse.common.exception.UnsupportedClientOperationException;
import com.linkedin.openhouse.common.test.cluster.PropertyOverrideContextInitializer;
import com.linkedin.openhouse.internal.catalog.CatalogConstants;
import com.linkedin.openhouse.internal.catalog.OpenHouseInternalCatalog;
import com.linkedin.openhouse.internal.catalog.ReplicaSchemaHistory;
import com.linkedin.openhouse.internal.catalog.model.HouseTable;
import com.linkedin.openhouse.internal.catalog.model.HouseTablePrimaryKey;
import com.linkedin.openhouse.internal.catalog.repository.HouseTableRepository;
import com.linkedin.openhouse.tables.api.spec.v0.request.components.ClusteringColumn;
import com.linkedin.openhouse.tables.api.spec.v0.request.components.History;
import com.linkedin.openhouse.tables.api.spec.v0.request.components.LockState;
import com.linkedin.openhouse.tables.api.spec.v0.request.components.Policies;
import com.linkedin.openhouse.tables.api.spec.v0.request.components.PolicyTag;
import com.linkedin.openhouse.tables.api.spec.v0.request.components.Retention;
import com.linkedin.openhouse.tables.api.spec.v0.request.components.RetentionColumnPattern;
import com.linkedin.openhouse.tables.api.spec.v0.request.components.TimePartitionSpec;
import com.linkedin.openhouse.tables.common.TableType;
import com.linkedin.openhouse.tables.config.TablesMvcConstants;
import com.linkedin.openhouse.tables.model.TableDto;
import com.linkedin.openhouse.tables.model.TableDtoPrimaryKey;
import com.linkedin.openhouse.tables.model.TableModelConstants;
import com.linkedin.openhouse.tables.readbridge.ReadBridgeConfigResolver;
import com.linkedin.openhouse.tables.repository.OpenHouseInternalRepository;
import com.linkedin.openhouse.tables.repository.PreservedKeyChecker;
import com.linkedin.openhouse.tables.repository.SchemaValidator;
import com.linkedin.openhouse.tables.repository.impl.InternalRepositoryUtils;
import com.linkedin.openhouse.tables.repository.impl.TablePolicyManager;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SchemaParser;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.UpdateSchema;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.iceberg.relocated.com.google.common.collect.Streams;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.mock.mockito.SpyBean;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Sort;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ContextConfiguration;
import org.springframework.test.util.AopTestUtils;
import org.springframework.web.context.request.RequestContextHolder;
import org.springframework.web.context.request.ServletRequestAttributes;

@SpringBootTest
@ContextConfiguration(initializers = PropertyOverrideContextInitializer.class)
@DirtiesContext(classMode = DirtiesContext.ClassMode.BEFORE_CLASS)
public class RepositoryTest {

  @Autowired HouseTableRepository houseTablesRepository;

  @Autowired HouseTablesH2Repository h2Repository;

  @SpyBean @Autowired OpenHouseInternalRepository openHouseInternalRepository;

  @Autowired StorageManager storageManager;

  @SpyBean @Autowired Catalog catalog;

  @Autowired SchemaValidator validator;

  @SpyBean @Autowired PreservedKeyChecker preservedKeyChecker;

  @SpyBean @Autowired StorageSelector storageSelector;

  @SpyBean @Autowired TablePolicyManager tablePolicyManager;

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void dropAfterOccupancyReadConflictsOnlyForConditionalLocks(boolean conditional) {
    String name = "dropped_before_lock_load";
    TableIdentifier id = TableIdentifier.of(OCCUPATION_DB, name);
    // The occupancy read saw a table, but it no longer exists when Iceberg loads it.
    Mockito.doReturn(Optional.of(HouseTable.builder().entityType("TABLE").build()))
        .when((OpenHouseInternalCatalog) catalog)
        .findEntityById(id);
    TableDto update =
        createDtoFor(name)
            .toBuilder()
            .tableVersion("/old/metadata.json")
            .conditionalLock(conditional)
            .build();
    Class<? extends RuntimeException> expected =
        conditional ? CommitFailedException.class : NoSuchTableException.class;
    Assertions.assertThrows(expected, () -> openHouseInternalRepository.save(update));
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void onlyConditionalLockRejectsARebasedPolicyUpdate(boolean conditional)
      throws AlreadyExistsException, HistoricPartitionColumnRemovedException,
          InvalidSchemaEvolutionException, RequestValidationFailureException,
          TableCountLimitExceededException, UnsupportedClientOperationException {
    TableDto created =
        openHouseInternalRepository.save(
            TABLE_DTO.toBuilder().tableVersion(INITIAL_TABLE_VERSION).build());
    TableIdentifier id = TableIdentifier.of(created.getDatabaseId(), created.getTableId());
    try {
      TableDto lock =
          created
              .toBuilder()
              .tableVersion(created.getTableLocation())
              .conditionalLock(conditional)
              .policies(
                  created
                      .getPolicies()
                      .toBuilder()
                      .lockState(LockState.builder().locked(true).build())
                      .build())
              .build();
      Mockito.doAnswer(
              invocation -> {
                Object staged = invocation.callRealMethod();
                catalog.loadTable(id).updateProperties().set("concurrent.write", "kept").commit();
                return staged;
              })
          .when(tablePolicyManager)
          .managePoliciesOnUpdateIfNeeded(Mockito.any(), Mockito.eq(lock), Mockito.anyMap());

      if (conditional) {
        Assertions.assertThrows(
            CommitFailedException.class, () -> openHouseInternalRepository.save(lock));
      } else {
        openHouseInternalRepository.save(lock);
      }
      TableDto after = openHouseInternalRepository.findById(getPrimaryKey(created)).get();
      Assertions.assertEquals("kept", after.getTableProperties().get("concurrent.write"));
      Assertions.assertEquals(!conditional, after.getPolicies().getLockState() != null);
    } finally {
      openHouseInternalRepository.deleteById(getPrimaryKey(created));
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"true", "false"})
  void testColumnDefaultPropertyCanBeAssignedOnceOnExistingTable(String value)
      throws AlreadyExistsException, HistoricPartitionColumnRemovedException,
          InvalidSchemaEvolutionException, RequestValidationFailureException,
          TableCountLimitExceededException, UnsupportedClientOperationException {
    String property = ReadBridgeConfigResolver.COLUMN_DEFAULTS_CAPABILITY_PROP;
    TableDto created =
        openHouseInternalRepository.save(
            TABLE_DTO
                .toBuilder()
                .tableId("columnDefaultFirstAssignment" + value)
                .tableVersion(INITIAL_TABLE_VERSION)
                .build());
    TableDtoPrimaryKey key = getPrimaryKey(created);
    try {
      Assertions.assertFalse(created.getTableProperties().containsKey(property));
      Map<String, String> properties = new HashMap<>(created.getTableProperties());
      properties.put(property, value);
      TableDto assigned =
          openHouseInternalRepository.save(
              created
                  .toBuilder()
                  .tableVersion(created.getTableLocation())
                  .tableProperties(properties)
                  .build());
      Assertions.assertEquals(value, assigned.getTableProperties().get(property));

      // An ordinary write can retain the committed value and change unrelated properties.
      properties = new HashMap<>(assigned.getTableProperties());
      properties.put("user.property", "updated");
      TableDto unchanged =
          openHouseInternalRepository.save(
              assigned
                  .toBuilder()
                  .tableVersion(assigned.getTableLocation())
                  .tableProperties(properties)
                  .build());
      Assertions.assertEquals(value, unchanged.getTableProperties().get(property));
      Assertions.assertEquals("updated", unchanged.getTableProperties().get("user.property"));

      Map<String, String> removed = new HashMap<>(unchanged.getTableProperties());
      removed.remove(property);
      if ("true".equals(value)) {
        Assertions.assertThrows(
            CommitRejectedException.class,
            () ->
                openHouseInternalRepository.save(
                    unchanged
                        .toBuilder()
                        .tableVersion(unchanged.getTableLocation())
                        .tableProperties(removed)
                        .build()));
        Assertions.assertEquals(
            value,
            openHouseInternalRepository.findById(key).get().getTableProperties().get(property));
      } else {
        TableDto afterRemove =
            openHouseInternalRepository.save(
                unchanged
                    .toBuilder()
                    .tableVersion(unchanged.getTableLocation())
                    .tableProperties(removed)
                    .build());
        Assertions.assertFalse(afterRemove.getTableProperties().containsKey(property));
      }
    } finally {
      openHouseInternalRepository.deleteById(key);
    }
  }

  /** How a lock test commits its change. */
  enum Write {
    UPDATE,
    REPLACE,
    STAGE_REPLACE,
    REPLICATION
  }

  @ParameterizedTest
  @MethodSource("changesToCommittedTrue")
  void testCommittedTrueColumnDefaultPropertyCannotBeChanged(Write write, String proposed)
      throws AlreadyExistsException, HistoricPartitionColumnRemovedException,
          InvalidSchemaEvolutionException, RequestValidationFailureException,
          TableCountLimitExceededException, UnsupportedClientOperationException {
    String property = ReadBridgeConfigResolver.COLUMN_DEFAULTS_CAPABILITY_PROP;
    Map<String, String> properties = new HashMap<>();
    properties.put(property, "true");
    properties.put(CatalogConstants.RTAS_ENABLED_TABLE_PROP, "true");
    properties.put(
        CatalogConstants.OPENHOUSE_IS_TABLE_REPLICATED_KEY,
        Boolean.toString(write == Write.REPLICATION));
    TableDto created =
        openHouseInternalRepository.save(
            TABLE_DTO
                .toBuilder()
                .tableId("columnDefaultImmutable" + write + proposed)
                .tableVersion(INITIAL_TABLE_VERSION)
                .policies(null)
                .tableProperties(properties)
                .build());
    TableDtoPrimaryKey key = getPrimaryKey(created);
    try {
      Assertions.assertEquals("true", created.getTableProperties().get(property));
      Map<String, String> changed = new HashMap<>(created.getTableProperties());
      if (proposed == null) {
        changed.remove(property);
      } else {
        changed.put(property, proposed);
      }
      if (write == Write.REPLICATION) {
        // This bypasses the repository's normal preserved-property eligibility checks.
        changed.put(CatalogConstants.OPENHOUSE_CLUSTERID_KEY, "source-cluster");
      }
      TableDto update =
          created
              .toBuilder()
              .tableVersion(created.getTableLocation())
              .tableProperties(changed)
              .replaceCommit(write == Write.REPLACE)
              .stageReplace(write == Write.STAGE_REPLACE)
              .build();
      Assertions.assertThrows(
          CommitRejectedException.class, () -> openHouseInternalRepository.save(update));
      TableDto persisted = openHouseInternalRepository.findById(key).get();
      Assertions.assertEquals("true", persisted.getTableProperties().get(property));
      Assertions.assertEquals(created.getTableLocation(), persisted.getTableLocation());

      // Rejection must not poison the unchanged version for a subsequent valid commit.
      Map<String, String> validProperties = new HashMap<>(persisted.getTableProperties());
      validProperties.put("user.property", "valid-after-rejection");
      openHouseInternalRepository.save(
          persisted
              .toBuilder()
              .tableVersion(persisted.getTableLocation())
              .tableProperties(validProperties)
              .build());
      TableDto updated = openHouseInternalRepository.findById(key).get();
      Assertions.assertEquals("true", updated.getTableProperties().get(property));
      Assertions.assertEquals(
          "valid-after-rejection", updated.getTableProperties().get("user.property"));
    } finally {
      openHouseInternalRepository.deleteById(key);
    }
  }

  static Stream<Arguments> changesToCommittedTrue() {
    return Stream.of(
        Arguments.of(Write.UPDATE, "false"),
        Arguments.of(Write.UPDATE, null),
        Arguments.of(Write.REPLACE, "false"),
        Arguments.of(Write.STAGE_REPLACE, "false"),
        Arguments.of(Write.REPLICATION, "false"),
        Arguments.of(Write.REPLICATION, null));
  }

  @ParameterizedTest
  @MethodSource("changesToCommittedFalse")
  void testCommittedFalseColumnDefaultPropertyCanBeChanged(Write write, String proposed)
      throws AlreadyExistsException, HistoricPartitionColumnRemovedException,
          InvalidSchemaEvolutionException, RequestValidationFailureException,
          TableCountLimitExceededException, UnsupportedClientOperationException {
    String property = ReadBridgeConfigResolver.COLUMN_DEFAULTS_CAPABILITY_PROP;
    Map<String, String> properties = new HashMap<>();
    properties.put(property, "false");
    properties.put(CatalogConstants.RTAS_ENABLED_TABLE_PROP, "true");
    properties.put(
        CatalogConstants.OPENHOUSE_IS_TABLE_REPLICATED_KEY,
        Boolean.toString(write == Write.REPLICATION));
    TableDto created =
        openHouseInternalRepository.save(
            TABLE_DTO
                .toBuilder()
                .tableId("columnDefaultMutableFalse" + write + proposed)
                .tableVersion(INITIAL_TABLE_VERSION)
                .policies(null)
                .tableProperties(properties)
                .build());
    TableDtoPrimaryKey key = getPrimaryKey(created);
    try {
      Map<String, String> changed = new HashMap<>(created.getTableProperties());
      if (proposed == null) {
        changed.remove(property);
      } else {
        changed.put(property, proposed);
      }
      if (write == Write.REPLICATION) {
        changed.put(CatalogConstants.OPENHOUSE_CLUSTERID_KEY, "source-cluster");
      }
      TableDto updated =
          openHouseInternalRepository.save(
              created
                  .toBuilder()
                  .tableVersion(created.getTableLocation())
                  .tableProperties(changed)
                  .replaceCommit(write == Write.REPLACE)
                  .stageReplace(write == Write.STAGE_REPLACE)
                  .build());
      Assertions.assertEquals(proposed, updated.getTableProperties().get(property));
    } finally {
      openHouseInternalRepository.deleteById(key);
    }
  }

  static Stream<Arguments> changesToCommittedFalse() {
    return Stream.of(
        Arguments.of(Write.UPDATE, "true"),
        Arguments.of(Write.UPDATE, null),
        Arguments.of(Write.REPLACE, "true"),
        Arguments.of(Write.STAGE_REPLACE, "true"),
        Arguments.of(Write.REPLICATION, "true"),
        Arguments.of(Write.REPLICATION, null));
  }

  @ParameterizedTest
  @MethodSource("writesWithAndWithoutTheOverride")
  void testOverrideHeaderBypassesColumnDefaultImmutability(Write write, boolean override)
      throws AlreadyExistsException, HistoricPartitionColumnRemovedException,
          InvalidSchemaEvolutionException, RequestValidationFailureException,
          TableCountLimitExceededException, UnsupportedClientOperationException {
    String property = ReadBridgeConfigResolver.COLUMN_DEFAULTS_CAPABILITY_PROP;
    TableDto created =
        openHouseInternalRepository.save(
            TABLE_DTO
                .toBuilder()
                .tableId("columnDefaultBypass" + write + override)
                .tableVersion(INITIAL_TABLE_VERSION)
                .policies(null)
                .tableProperties(
                    Map.of(property, "true", CatalogConstants.RTAS_ENABLED_TABLE_PROP, "true"))
                .build());
    TableDtoPrimaryKey key = getPrimaryKey(created);
    try {
      Map<String, String> changed = new HashMap<>(created.getTableProperties());
      changed.put(property, "false");
      TableDto request =
          created
              .toBuilder()
              .tableVersion(created.getTableLocation())
              .tableProperties(changed)
              .replaceCommit(write == Write.REPLACE)
              .stageReplace(write == Write.STAGE_REPLACE)
              .build();
      if (!override) {
        Assertions.assertThrows(
            CommitRejectedException.class, () -> openHouseInternalRepository.save(request));
        Assertions.assertEquals(
            "true",
            openHouseInternalRepository.findById(key).get().getTableProperties().get(property));
        return;
      }
      MockHttpServletRequest httpRequest = new MockHttpServletRequest();
      httpRequest.addHeader(TablesMvcConstants.HTTP_HEADER_COLUMN_DEFAULT_POLICY_BYPASS, "true");
      RequestContextHolder.setRequestAttributes(new ServletRequestAttributes(httpRequest));
      TableDto updated = openHouseInternalRepository.save(request);
      Assertions.assertEquals("false", updated.getTableProperties().get(property));
      if (write != Write.STAGE_REPLACE) {
        Assertions.assertEquals(
            "false",
            openHouseInternalRepository.findById(key).get().getTableProperties().get(property));
      }
    } finally {
      RequestContextHolder.resetRequestAttributes();
      openHouseInternalRepository.deleteById(key);
    }
  }

  static Stream<Arguments> writesWithAndWithoutTheOverride() {
    return Stream.of(
        Arguments.of(Write.UPDATE, true),
        Arguments.of(Write.REPLACE, true),
        Arguments.of(Write.STAGE_REPLACE, true),
        Arguments.of(Write.UPDATE, false),
        Arguments.of(Write.REPLACE, false));
  }

  @ParameterizedTest
  @ValueSource(strings = {"true", "false"})
  void testReplacePreservesCommittedColumnDefaultProperty(String value)
      throws AlreadyExistsException, HistoricPartitionColumnRemovedException,
          InvalidSchemaEvolutionException, RequestValidationFailureException,
          TableCountLimitExceededException, UnsupportedClientOperationException {
    String property = ReadBridgeConfigResolver.COLUMN_DEFAULTS_CAPABILITY_PROP;
    TableDto created =
        openHouseInternalRepository.save(
            TABLE_DTO
                .toBuilder()
                .tableId("columnDefaultReplace" + value)
                .tableVersion(INITIAL_TABLE_VERSION)
                .policies(null)
                .tableProperties(
                    Map.of(property, value, CatalogConstants.RTAS_ENABLED_TABLE_PROP, "true"))
                .build());
    TableDtoPrimaryKey key = getPrimaryKey(created);
    try {
      TableDto unchanged =
          openHouseInternalRepository.save(
              created
                  .toBuilder()
                  .tableVersion(created.getTableLocation())
                  .replaceCommit(true)
                  .build());
      Assertions.assertEquals(value, unchanged.getTableProperties().get(property));

      // Iceberg replacement merges properties. Omitting the key must retain its value.
      Map<String, String> omitted = new HashMap<>(unchanged.getTableProperties());
      omitted.remove(property);
      TableDto replaced =
          openHouseInternalRepository.save(
              unchanged
                  .toBuilder()
                  .tableVersion(unchanged.getTableLocation())
                  .tableProperties(omitted)
                  .replaceCommit(true)
                  .build());
      Assertions.assertEquals(value, replaced.getTableProperties().get(property));
      Assertions.assertEquals(
          value,
          openHouseInternalRepository.findById(key).get().getTableProperties().get(property));
    } finally {
      openHouseInternalRepository.deleteById(key);
    }
  }

  @Test
  void extractReservedProps() {
    // create an input map with some key-value pairs
    Map<String, String> inputMap = new HashMap<>();
    inputMap.put("openhouse.key1", "value1");
    inputMap.put("otherKey1", "value2");
    inputMap.put("openhouse.key2", "value3");
    TableDto mockTableDto = Mockito.mock(TableDto.class);

    // call the method to extract the reserved props
    // Casting towards a specific implementation here.
    Map<String, String> result =
        InternalRepositoryUtils.extractPreservedProps(inputMap, mockTableDto, preservedKeyChecker);

    // assert that the result map has the expected size and contents
    Assertions.assertEquals(2, result.size());
    Assertions.assertEquals("value1", result.get("openhouse.key1"));
    Assertions.assertEquals("value3", result.get("openhouse.key2"));

    // Test empty map make sure no exception
    inputMap.clear();
    result =
        InternalRepositoryUtils.extractPreservedProps(inputMap, mockTableDto, preservedKeyChecker);
    Assertions.assertEquals(0, result.size());
  }

  @Test
  void testPoliciesKeyIsPreserved() {
    // Verify that 'policies' is recognized as a preserved key
    Assertions.assertTrue(preservedKeyChecker.isKeyPreserved("policies"));
    Assertions.assertFalse(preservedKeyChecker.isKeyPreserved("userKey"));

    // Verify that extractPreservedProps includes 'policies'
    Map<String, String> inputMap = new HashMap<>();
    inputMap.put("openhouse.key1", "value1");
    inputMap.put("policies", "{\"retention\":{\"count\":3,\"granularity\":\"HOUR\"}}");
    inputMap.put("userKey", "userValue");
    TableDto mockTableDto = Mockito.mock(TableDto.class);

    Map<String, String> result =
        InternalRepositoryUtils.extractPreservedProps(inputMap, mockTableDto, preservedKeyChecker);

    Assertions.assertEquals(2, result.size());
    Assertions.assertTrue(result.containsKey("openhouse.key1"));
    Assertions.assertTrue(result.containsKey("policies"));
    Assertions.assertFalse(result.containsKey("userKey"));
  }

  @Test
  public void testUpdateTableWithModifiedPoliciesInTablePropsBlocked()
      throws AlreadyExistsException, HistoricPartitionColumnRemovedException,
          InvalidSchemaEvolutionException, RequestValidationFailureException,
          TableCountLimitExceededException, UnsupportedClientOperationException {
    // Create a table with policies
    TableDto createDto =
        TABLE_DTO
            .toBuilder()
            .tableId("tblPoliciesPreserved")
            .tableVersion(INITIAL_TABLE_VERSION)
            .policies(TABLE_POLICIES)
            .build();
    TableDto createdDto = openHouseInternalRepository.save(createDto);

    // Attempt to update the table with modified 'policies' in tableProperties
    Map<String, String> updatedTableProps = new HashMap<>(createdDto.getTableProperties());
    updatedTableProps.put("policies", "{}");
    TableDto updateDto =
        createdDto
            .toBuilder()
            .tableId("tblPoliciesPreserved")
            .tableVersion(createdDto.getTableLocation())
            .tableProperties(updatedTableProps)
            .build();

    UnsupportedClientOperationException e =
        Assertions.assertThrows(
            UnsupportedClientOperationException.class,
            () -> openHouseInternalRepository.save(updateDto));
    Assertions.assertTrue(e.getMessage().contains("policies"));

    // Cleanup
    TableDtoPrimaryKey primaryKey =
        TableDtoPrimaryKey.builder()
            .tableId("tblPoliciesPreserved")
            .databaseId(TABLE_DTO.getDatabaseId())
            .build();
    openHouseInternalRepository.deleteById(primaryKey);
    Assertions.assertFalse(openHouseInternalRepository.existsById(primaryKey));
  }

  @Test
  public void testReplaceMergesExistingPolicies()
      throws AlreadyExistsException, HistoricPartitionColumnRemovedException,
          InvalidSchemaEvolutionException, RequestValidationFailureException,
          TableCountLimitExceededException, UnsupportedClientOperationException {
    // Create a table with a retention policy and RTAS enabled.
    Map<String, String> props = new HashMap<>();
    props.put(CatalogConstants.RTAS_ENABLED_TABLE_PROP, "true");
    TableDto createDto =
        TABLE_DTO
            .toBuilder()
            .tableId("tblReplaceMergesPolicies")
            .tableVersion(INITIAL_TABLE_VERSION)
            .timePartitioning(null)
            .clustering(null)
            .tableProperties(props)
            .policies(TABLE_POLICIES_COMPLEX)
            .build();
    TableDto createdDto = openHouseInternalRepository.save(createDto);
    Assertions.assertNotNull(createdDto.getPolicies());
    Assertions.assertNotNull(createdDto.getPolicies().getRetention());

    // CREATE OR REPLACE (RTAS) the table WITHOUT specifying policies.
    TableDto replaceDto =
        createdDto
            .toBuilder()
            .tableVersion(createdDto.getTableLocation())
            .policies(null)
            .replaceCommit(true)
            .build();
    TableDto replacedDto = openHouseInternalRepository.save(replaceDto);

    // Policies must be carried forward (merged), not silently wiped.
    Assertions.assertNotNull(replacedDto.getPolicies(), "RTAS wiped the policies plane");
    Assertions.assertNotNull(
        replacedDto.getPolicies().getRetention(), "RTAS dropped the retention policy");
    Assertions.assertEquals(
        createdDto.getPolicies().getRetention().getCount(),
        replacedDto.getPolicies().getRetention().getCount(),
        "RTAS changed the retention policy");

    // Cleanup
    TableDtoPrimaryKey replacePk =
        TableDtoPrimaryKey.builder()
            .tableId("tblReplaceMergesPolicies")
            .databaseId(TABLE_DTO.getDatabaseId())
            .build();
    openHouseInternalRepository.deleteById(replacePk);
    Assertions.assertFalse(openHouseInternalRepository.existsById(replacePk));
  }

  @Test
  public void testReplaceAppliesRequestedPolicies()
      throws AlreadyExistsException, HistoricPartitionColumnRemovedException,
          InvalidSchemaEvolutionException, RequestValidationFailureException,
          TableCountLimitExceededException, UnsupportedClientOperationException {
    // Create a table with a retention policy (count=3) and RTAS enabled.
    Map<String, String> props = new HashMap<>();
    props.put(CatalogConstants.RTAS_ENABLED_TABLE_PROP, "true");
    TableDto createDto =
        TABLE_DTO
            .toBuilder()
            .tableId("tblReplaceAppliesPolicies")
            .tableVersion(INITIAL_TABLE_VERSION)
            .tableProperties(props)
            .policies(
                Policies.builder()
                    .retention(
                        Retention.builder()
                            .count(3)
                            .granularity(TimePartitionSpec.Granularity.HOUR)
                            .build())
                    .build())
            .build();
    TableDto createdDto = openHouseInternalRepository.save(createDto);
    Assertions.assertEquals(3, createdDto.getPolicies().getRetention().getCount());

    // RTAS that PROVIDES a new retention policy -> the request's policy must be applied.
    TableDto replaceDto =
        createdDto
            .toBuilder()
            .tableVersion(createdDto.getTableLocation())
            .policies(
                Policies.builder()
                    .retention(
                        Retention.builder()
                            .count(8)
                            .granularity(TimePartitionSpec.Granularity.HOUR)
                            .build())
                    .build())
            .replaceCommit(true)
            .build();
    TableDto replacedDto = openHouseInternalRepository.save(replaceDto);

    Assertions.assertEquals(
        8,
        replacedDto.getPolicies().getRetention().getCount(),
        "RTAS should apply the retention policy provided on the request");

    // Cleanup
    TableDtoPrimaryKey appliesPk =
        TableDtoPrimaryKey.builder()
            .tableId("tblReplaceAppliesPolicies")
            .databaseId(TABLE_DTO.getDatabaseId())
            .build();
    openHouseInternalRepository.deleteById(appliesPk);
    Assertions.assertFalse(openHouseInternalRepository.existsById(appliesPk));
  }

  @Test
  public void testReplaceWithPartialPoliciesPreservesSharing()
      throws AlreadyExistsException, HistoricPartitionColumnRemovedException,
          InvalidSchemaEvolutionException, RequestValidationFailureException,
          TableCountLimitExceededException, UnsupportedClientOperationException {
    // Create a table with sharing enabled AND a retention policy, RTAS enabled.
    Map<String, String> props = new HashMap<>();
    props.put(CatalogConstants.RTAS_ENABLED_TABLE_PROP, "true");
    TableDto createDto =
        TABLE_DTO
            .toBuilder()
            .tableId("tblReplacePreservesSharing")
            .tableVersion(INITIAL_TABLE_VERSION)
            .tableProperties(props)
            .policies(
                Policies.builder()
                    .sharingEnabled(true)
                    .retention(
                        Retention.builder()
                            .count(3)
                            .granularity(TimePartitionSpec.Granularity.HOUR)
                            .build())
                    .build())
            .build();
    TableDto createdDto = openHouseInternalRepository.save(createDto);
    Assertions.assertTrue(createdDto.getPolicies().isSharingEnabled());

    // RTAS with a PARTIAL policies payload (retention only, sharing omitted). sharingEnabled is a
    // primitive boolean, so an omitted value is indistinguishable from false; the merge must carry
    // the existing table's sharing forward rather than silently disable it.
    TableDto replaceDto =
        createdDto
            .toBuilder()
            .tableVersion(createdDto.getTableLocation())
            .policies(
                Policies.builder()
                    .retention(
                        Retention.builder()
                            .count(8)
                            .granularity(TimePartitionSpec.Granularity.HOUR)
                            .build())
                    .build())
            .replaceCommit(true)
            .build();
    TableDto replacedDto = openHouseInternalRepository.save(replaceDto);

    Assertions.assertTrue(
        replacedDto.getPolicies().isSharingEnabled(),
        "RTAS with a partial policies payload disabled sharing (expected it to be preserved)");
    Assertions.assertEquals(
        8,
        replacedDto.getPolicies().getRetention().getCount(),
        "RTAS should apply the retention policy provided on the request");

    // Cleanup
    TableDtoPrimaryKey pk =
        TableDtoPrimaryKey.builder()
            .tableId("tblReplacePreservesSharing")
            .databaseId(TABLE_DTO.getDatabaseId())
            .build();
    openHouseInternalRepository.deleteById(pk);
    Assertions.assertFalse(openHouseInternalRepository.existsById(pk));
  }

  @Test
  public void testReplaceWithPartialPoliciesPreservesOmittedPlanes()
      throws AlreadyExistsException, HistoricPartitionColumnRemovedException,
          InvalidSchemaEvolutionException, RequestValidationFailureException,
          TableCountLimitExceededException, UnsupportedClientOperationException {
    // Create a table with BOTH a retention and a history policy, RTAS enabled.
    Map<String, String> props = new HashMap<>();
    props.put(CatalogConstants.RTAS_ENABLED_TABLE_PROP, "true");
    TableDto createDto =
        TABLE_DTO
            .toBuilder()
            .tableId("tblReplacePreservesOmittedPlanes")
            .tableVersion(INITIAL_TABLE_VERSION)
            .tableProperties(props)
            .policies(
                Policies.builder()
                    .retention(
                        Retention.builder()
                            .count(3)
                            .granularity(TimePartitionSpec.Granularity.HOUR)
                            .build())
                    .history(
                        History.builder()
                            .maxAge(24)
                            .granularity(TimePartitionSpec.Granularity.HOUR)
                            .build())
                    .build())
            .build();
    TableDto createdDto = openHouseInternalRepository.save(createDto);
    Assertions.assertEquals(24, createdDto.getPolicies().getHistory().getMaxAge());

    // RTAS that overrides ONLY retention. The omitted history plane must be carried forward.
    TableDto replaceDto =
        createdDto
            .toBuilder()
            .tableVersion(createdDto.getTableLocation())
            .policies(
                Policies.builder()
                    .retention(
                        Retention.builder()
                            .count(8)
                            .granularity(TimePartitionSpec.Granularity.HOUR)
                            .build())
                    .build())
            .replaceCommit(true)
            .build();
    TableDto replacedDto = openHouseInternalRepository.save(replaceDto);

    Assertions.assertEquals(
        8,
        replacedDto.getPolicies().getRetention().getCount(),
        "RTAS should apply the retention policy provided on the request");
    Assertions.assertNotNull(
        replacedDto.getPolicies().getHistory(),
        "RTAS dropped the omitted history plane (expected it to be carried forward)");
    Assertions.assertEquals(
        24,
        replacedDto.getPolicies().getHistory().getMaxAge(),
        "RTAS changed the carried-forward history policy");

    // Cleanup
    TableDtoPrimaryKey pk =
        TableDtoPrimaryKey.builder()
            .tableId("tblReplacePreservesOmittedPlanes")
            .databaseId(TABLE_DTO.getDatabaseId())
            .build();
    openHouseInternalRepository.deleteById(pk);
    Assertions.assertFalse(openHouseInternalRepository.existsById(pk));
  }

  @Test
  public void testReplaceOverwritesColumnTags()
      throws AlreadyExistsException, HistoricPartitionColumnRemovedException,
          InvalidSchemaEvolutionException, RequestValidationFailureException,
          TableCountLimitExceededException, UnsupportedClientOperationException {
    // Create a table whose only policy is a column tag on col1, RTAS enabled.
    Map<String, String> props = new HashMap<>();
    props.put(CatalogConstants.RTAS_ENABLED_TABLE_PROP, "true");
    TableDto createDto =
        TABLE_DTO
            .toBuilder()
            .tableId("tblReplaceOverwritesColumnTags")
            .tableVersion(INITIAL_TABLE_VERSION)
            .tableProperties(props)
            .policies(
                Policies.builder()
                    .columnTags(
                        Collections.singletonMap(
                            "col1",
                            PolicyTag.builder()
                                .tags(Collections.singleton(PolicyTag.Tag.PII))
                                .build()))
                    .build())
            .build();
    TableDto createdDto = openHouseInternalRepository.save(createDto);
    Assertions.assertTrue(createdDto.getPolicies().getColumnTags().containsKey("col1"));

    // RTAS that provides a NON-EMPTY column-tags map. Column tags use overwrite semantics: the
    // request's map replaces the existing map wholesale, so col1's tag is dropped and only col2's
    // is present.
    TableDto replaceDto =
        createdDto
            .toBuilder()
            .tableVersion(createdDto.getTableLocation())
            .policies(
                Policies.builder()
                    .columnTags(
                        Collections.singletonMap(
                            "col2",
                            PolicyTag.builder()
                                .tags(Collections.singleton(PolicyTag.Tag.HC))
                                .build()))
                    .build())
            .replaceCommit(true)
            .build();
    TableDto replacedDto = openHouseInternalRepository.save(replaceDto);

    Assertions.assertTrue(
        replacedDto.getPolicies().getColumnTags().containsKey("col2"),
        "RTAS should apply the column tags provided on the request");
    Assertions.assertFalse(
        replacedDto.getPolicies().getColumnTags().containsKey("col1"),
        "column tags use overwrite semantics: the request's map should replace the existing map "
            + "wholesale, dropping col1");

    // Cleanup
    TableDtoPrimaryKey pk =
        TableDtoPrimaryKey.builder()
            .tableId("tblReplaceOverwritesColumnTags")
            .databaseId(TABLE_DTO.getDatabaseId())
            .build();
    openHouseInternalRepository.deleteById(pk);
    Assertions.assertFalse(openHouseInternalRepository.existsById(pk));
  }

  @Test
  public void testReplaceWithPartialPoliciesPreservesColumnTags()
      throws AlreadyExistsException, HistoricPartitionColumnRemovedException,
          InvalidSchemaEvolutionException, RequestValidationFailureException,
          TableCountLimitExceededException, UnsupportedClientOperationException {
    // Create a table whose only policy is a column tag on col1, RTAS enabled.
    Map<String, String> props = new HashMap<>();
    props.put(CatalogConstants.RTAS_ENABLED_TABLE_PROP, "true");
    TableDto createDto =
        TABLE_DTO
            .toBuilder()
            .tableId("tblReplacePreservesColumnTags")
            .tableVersion(INITIAL_TABLE_VERSION)
            .tableProperties(props)
            .policies(
                Policies.builder()
                    .columnTags(
                        Collections.singletonMap(
                            "col1",
                            PolicyTag.builder()
                                .tags(Collections.singleton(PolicyTag.Tag.PII))
                                .build()))
                    .build())
            .build();
    TableDto createdDto = openHouseInternalRepository.save(createDto);
    Assertions.assertTrue(createdDto.getPolicies().getColumnTags().containsKey("col1"));

    // RTAS with a non-empty policies payload that provides retention but omits column tags. Because
    // column tags treat an absent or empty map the same as "not provided," the existing tags must
    // be carried forward rather than wiped.
    TableDto replaceDto =
        createdDto
            .toBuilder()
            .tableVersion(createdDto.getTableLocation())
            .policies(
                Policies.builder()
                    .retention(
                        Retention.builder()
                            .count(8)
                            .granularity(TimePartitionSpec.Granularity.HOUR)
                            .build())
                    .build())
            .replaceCommit(true)
            .build();
    TableDto replacedDto = openHouseInternalRepository.save(replaceDto);

    Assertions.assertEquals(
        8,
        replacedDto.getPolicies().getRetention().getCount(),
        "RTAS should apply the retention policy provided on the request");
    Assertions.assertTrue(
        replacedDto.getPolicies().getColumnTags().containsKey("col1"),
        "RTAS with a partial policies payload dropped the existing column tags (expected them to be "
            + "carried forward)");

    // Cleanup
    TableDtoPrimaryKey pk =
        TableDtoPrimaryKey.builder()
            .tableId("tblReplacePreservesColumnTags")
            .databaseId(TABLE_DTO.getDatabaseId())
            .build();
    openHouseInternalRepository.deleteById(pk);
    Assertions.assertFalse(openHouseInternalRepository.existsById(pk));
  }

  @Test
  public void testReplaceFailsWhenRetentionColumnDroppedFromSchema()
      throws AlreadyExistsException, HistoricPartitionColumnRemovedException,
          InvalidSchemaEvolutionException, RequestValidationFailureException,
          TableCountLimitExceededException, UnsupportedClientOperationException {
    // A table whose retention policy points at a column, with RTAS enabled.
    Schema oldSchema =
        new Schema(
            required(1, "id", Types.StringType.get()),
            required(2, "datepartition", Types.StringType.get()));
    Map<String, String> props = new HashMap<>();
    props.put(CatalogConstants.RTAS_ENABLED_TABLE_PROP, "true");
    TableDto createDto =
        TABLE_DTO
            .toBuilder()
            .tableId("tblReplaceDropsRetentionColumn")
            .tableVersion(INITIAL_TABLE_VERSION)
            .schema(SchemaParser.toJson(oldSchema, false))
            .timePartitioning(null)
            .clustering(null)
            .tableProperties(props)
            .policies(
                Policies.builder()
                    .retention(
                        Retention.builder()
                            .count(3)
                            .granularity(TimePartitionSpec.Granularity.DAY)
                            .columnPattern(
                                RetentionColumnPattern.builder()
                                    .columnName("datepartition")
                                    .pattern("yyyy-MM-dd")
                                    .build())
                            .build())
                    .build())
            .build();
    TableDto createdDto = openHouseInternalRepository.save(createDto);
    Assertions.assertNotNull(createdDto.getPolicies().getRetention());

    // RTAS whose new schema no longer has the retention column. The carried-over retention policy
    // is unsatisfiable, so the staged replace must fail before any data is written.
    TableDto stageReplaceDto =
        createdDto
            .toBuilder()
            .tableVersion(createdDto.getTableLocation())
            .schema(
                SchemaParser.toJson(new Schema(required(1, "id", Types.StringType.get())), false))
            .policies(null)
            .stageReplace(true)
            .build();

    RequestValidationFailureException thrown =
        Assertions.assertThrows(
            RequestValidationFailureException.class,
            () -> openHouseInternalRepository.save(stageReplaceDto));
    Assertions.assertTrue(
        thrown.getMessage().contains("retention policy is incompatible with the new schema"),
        "Unexpected failure message: " + thrown.getMessage());

    // Cleanup
    TableDtoPrimaryKey pk =
        TableDtoPrimaryKey.builder()
            .tableId("tblReplaceDropsRetentionColumn")
            .databaseId(TABLE_DTO.getDatabaseId())
            .build();
    openHouseInternalRepository.deleteById(pk);
    Assertions.assertFalse(openHouseInternalRepository.existsById(pk));
  }

  @Test
  public void testReplaceFailsWhenTimePartitioningDropped()
      throws AlreadyExistsException, HistoricPartitionColumnRemovedException,
          InvalidSchemaEvolutionException, RequestValidationFailureException,
          TableCountLimitExceededException, UnsupportedClientOperationException {
    // A time-partitioned table with a plain retention policy, with RTAS enabled.
    Map<String, String> props = new HashMap<>();
    props.put(CatalogConstants.RTAS_ENABLED_TABLE_PROP, "true");
    TableDto createDto =
        TABLE_DTO
            .toBuilder()
            .tableId("tblReplaceDropsTimePartitioning")
            .tableVersion(INITIAL_TABLE_VERSION)
            .tableProperties(props)
            .policies(Policies.builder().retention(RETENTION_POLICY).build())
            .build();
    TableDto createdDto = openHouseInternalRepository.save(createDto);
    Assertions.assertNotNull(createdDto.getPolicies().getRetention());

    // RTAS that produces an unpartitioned table. Retention without a column pattern cannot be
    // applied to an unpartitioned table, so the replace must fail.
    TableDto stageReplaceDto =
        createdDto
            .toBuilder()
            .tableVersion(createdDto.getTableLocation())
            .timePartitioning(null)
            .clustering(null)
            .policies(null)
            .stageReplace(true)
            .build();

    RequestValidationFailureException thrown =
        Assertions.assertThrows(
            RequestValidationFailureException.class,
            () -> openHouseInternalRepository.save(stageReplaceDto));
    Assertions.assertTrue(
        thrown.getMessage().contains("retention policy is incompatible with the new schema"),
        "Unexpected failure message: " + thrown.getMessage());

    // Cleanup
    TableDtoPrimaryKey pk =
        TableDtoPrimaryKey.builder()
            .tableId("tblReplaceDropsTimePartitioning")
            .databaseId(TABLE_DTO.getDatabaseId())
            .build();
    openHouseInternalRepository.deleteById(pk);
    Assertions.assertFalse(openHouseInternalRepository.existsById(pk));
  }

  @Test
  public void testReplaceSucceedsWhenRetentionColumnRetained()
      throws AlreadyExistsException, HistoricPartitionColumnRemovedException,
          InvalidSchemaEvolutionException, RequestValidationFailureException,
          TableCountLimitExceededException, UnsupportedClientOperationException {
    // Same setup as testReplaceFailsWhenRetentionColumnDroppedFromSchema, except the new schema
    // keeps the retention column. The replace must be allowed.
    Schema schema =
        new Schema(
            required(1, "id", Types.StringType.get()),
            required(2, "datepartition", Types.StringType.get()));
    Map<String, String> props = new HashMap<>();
    props.put(CatalogConstants.RTAS_ENABLED_TABLE_PROP, "true");
    Retention retention =
        Retention.builder()
            .count(3)
            .granularity(TimePartitionSpec.Granularity.DAY)
            .columnPattern(
                RetentionColumnPattern.builder()
                    .columnName("datepartition")
                    .pattern("yyyy-MM-dd")
                    .build())
            .build();
    TableDto createDto =
        TABLE_DTO
            .toBuilder()
            .tableId("tblReplaceKeepsRetentionColumn")
            .tableVersion(INITIAL_TABLE_VERSION)
            .schema(SchemaParser.toJson(schema, false))
            .timePartitioning(null)
            .clustering(null)
            .tableProperties(props)
            .policies(Policies.builder().retention(retention).build())
            .build();
    TableDto createdDto = openHouseInternalRepository.save(createDto);

    TableDto stageReplaceDto =
        createdDto
            .toBuilder()
            .tableVersion(createdDto.getTableLocation())
            .schema(
                SchemaParser.toJson(
                    new Schema(
                        required(1, "id", Types.StringType.get()),
                        required(2, "datepartition", Types.StringType.get()),
                        required(3, "extra", Types.StringType.get())),
                    false))
            .policies(null)
            .stageReplace(true)
            .build();
    TableDto replacedDto = openHouseInternalRepository.save(stageReplaceDto);

    Assertions.assertEquals(
        "datepartition",
        replacedDto.getPolicies().getRetention().getColumnPattern().getColumnName(),
        "RTAS should carry the still-valid retention policy forward");

    // Cleanup
    TableDtoPrimaryKey pk =
        TableDtoPrimaryKey.builder()
            .tableId("tblReplaceKeepsRetentionColumn")
            .databaseId(TABLE_DTO.getDatabaseId())
            .build();
    openHouseInternalRepository.deleteById(pk);
    Assertions.assertFalse(openHouseInternalRepository.existsById(pk));
  }

  @Test
  public void testReplacePartitionColumnDropEnabledAllowsReplacement()
      throws AlreadyExistsException, HistoricPartitionColumnRemovedException,
          InvalidSchemaEvolutionException, RequestValidationFailureException,
          TableCountLimitExceededException, UnsupportedClientOperationException {
    TableDtoPrimaryKey primaryKey =
        getPrimaryKey(TABLE_DTO.toBuilder().tableId("tblPartitionColumnDropEnabled").build());
    try {
      TableDto existing = createTableWithFormerPartitionColumn(primaryKey, true);
      TableDto replacement =
          existing
              .toBuilder()
              .tableVersion(existing.getTableLocation())
              .schema(SchemaParser.toJson(new Schema(optional(1, "data", Types.StringType.get()))))
              .stageReplace(true)
              .replaceCommit(false)
              .build();
      Schema expected = new Schema(optional(2, "data", Types.StringType.get()));

      TableDto staged = openHouseInternalRepository.save(replacement);
      Assertions.assertEquals(
          expected.asStruct(), SchemaParser.fromJson(staged.getSchema()).asStruct());

      openHouseInternalRepository.save(
          replacement.toBuilder().stageReplace(false).replaceCommit(true).build());
      TableDto after =
          openHouseInternalRepository.findById(primaryKey).orElseThrow(NoSuchElementException::new);
      Assertions.assertEquals(
          expected.asStruct(), SchemaParser.fromJson(after.getSchema()).asStruct());
    } finally {
      openHouseInternalRepository.deleteById(primaryKey);
    }
  }

  @Test
  public void testReplacePartitionColumnDropDisabledIsRejected()
      throws AlreadyExistsException, HistoricPartitionColumnRemovedException,
          InvalidSchemaEvolutionException, RequestValidationFailureException,
          TableCountLimitExceededException, UnsupportedClientOperationException {
    TableDtoPrimaryKey primaryKey =
        getPrimaryKey(TABLE_DTO.toBuilder().tableId("tblPartitionColumnDropDisabled").build());
    try {
      TableDto existing = createTableWithFormerPartitionColumn(primaryKey, false);
      TableDto replacement =
          existing
              .toBuilder()
              .tableVersion(existing.getTableLocation())
              .schema(SchemaParser.toJson(new Schema(optional(1, "data", Types.StringType.get()))))
              .stageReplace(true)
              .replaceCommit(false)
              .build();
      HistoricPartitionColumnRemovedException exception =
          Assertions.assertThrows(
              HistoricPartitionColumnRemovedException.class,
              () -> openHouseInternalRepository.save(replacement));
      Assertions.assertEquals("id", exception.getColumnName());
      Assertions.assertEquals(
          "RTAS does not support dropping a partition column [id]. Only removing partitioning is allowed",
          exception.getMessage());

      HistoricPartitionColumnRemovedException commitException =
          Assertions.assertThrows(
              HistoricPartitionColumnRemovedException.class,
              () ->
                  openHouseInternalRepository.save(
                      replacement.toBuilder().stageReplace(false).replaceCommit(true).build()));
      Assertions.assertEquals(exception.getMessage(), commitException.getMessage());
    } finally {
      openHouseInternalRepository.deleteById(primaryKey);
    }
  }

  @Test
  public void testOpenHouseRepository()
      throws AlreadyExistsException, HistoricPartitionColumnRemovedException,
          InvalidSchemaEvolutionException, RequestValidationFailureException,
          TableCountLimitExceededException, UnsupportedClientOperationException {
    TableDto creationDTO = TABLE_DTO.toBuilder().tableVersion(INITIAL_TABLE_VERSION).build();

    openHouseInternalRepository.save(creationDTO);

    TableDtoPrimaryKey key = getPrimaryKey(creationDTO);

    TableDto table =
        openHouseInternalRepository.findById(key).orElseThrow(NoSuchElementException::new);
    verifyTable(table);

    HouseTable houseTable =
        houseTablesRepository
            .findById(getHouseTablePrimaryKey(key))
            .orElseThrow(NoSuchElementException::new);
    verifyTable(houseTable);

    Assertions.assertTrue(openHouseInternalRepository.existsById(key));

    openHouseInternalRepository.deleteById(key);
    Assertions.assertFalse(openHouseInternalRepository.existsById(key));
  }

  @Test
  public void testConcurrentRepoOps()
      throws AlreadyExistsException, HistoricPartitionColumnRemovedException,
          InvalidSchemaEvolutionException, RequestValidationFailureException,
          TableCountLimitExceededException, UnsupportedClientOperationException {
    TableDto creationDTO = TABLE_DTO.toBuilder().tableVersion(INITIAL_TABLE_VERSION).build();
    TableDtoPrimaryKey key = getPrimaryKey(creationDTO);
    openHouseInternalRepository.save(creationDTO);

    // Advisory occupancy is stubbed free, yet the create still fails with AlreadyExists because
    // Iceberg's create sees the existing same-name table (not the server-side cross-type guard).
    TableDto existedDto = creationDTO.toBuilder().tableVersion(INITIAL_TABLE_VERSION).build();
    TableIdentifier tableIdentifier =
        TableIdentifier.of(creationDTO.getDatabaseId(), creationDTO.getTableId());
    Mockito.doReturn(Optional.empty())
        .when((OpenHouseInternalCatalog) catalog)
        .findEntityById(tableIdentifier);

    Assertions.assertThrows(
        org.apache.iceberg.exceptions.AlreadyExistsException.class,
        () -> openHouseInternalRepository.save(existedDto));

    openHouseInternalRepository.deleteById(key);
    Assertions.assertFalse(openHouseInternalRepository.existsById(key));
  }

  /**
   * Testing edge cases for tblprops. For normal behavior see {@link
   * TablesControllerTest#testUpdateProperties()}
   */
  @Test
  public void testTblPropsCornerCases()
      throws AlreadyExistsException, HistoricPartitionColumnRemovedException,
          InvalidSchemaEvolutionException, RequestValidationFailureException,
          TableCountLimitExceededException, UnsupportedClientOperationException {
    Map<String, String> userProps = new HashMap<>();
    userProps.put("tableId", "foo"); /* make sure such key shouldn't confuse table service*/
    userProps.put(
        TableProperties.DEFAULT_FILE_FORMAT, "avro"); /* make sure such key will be preserved */
    userProps.put(TableProperties.FORMAT_VERSION, "1"); /* make sure such key will be overwritten */
    TableDto createDto =
        TABLE_DTO
            .toBuilder()
            .tableVersion(INITIAL_TABLE_VERSION)
            .tableProperties(userProps)
            .build();

    TableDto returnedDto = openHouseInternalRepository.save(createDto);
    Assertions.assertNotNull(returnedDto.getTableProperties());
    Assertions.assertFalse(returnedDto.getTableProperties().isEmpty());
    Assertions.assertEquals(returnedDto.getTableProperties().get("tableId"), "foo");
    Assertions.assertEquals(
        returnedDto.getTableProperties().get("openhouse.tableId"), TABLE_DTO.getTableId());
    Assertions.assertEquals(
        returnedDto.getTableProperties().get(TableProperties.DEFAULT_FILE_FORMAT).toLowerCase(),
        "avro");
    Table table =
        catalog.loadTable(TableIdentifier.of(TABLE_DTO.getDatabaseId(), TABLE_DTO.getTableId()));
    Assertions.assertEquals(((BaseTable) table).operations().current().formatVersion(), 2);
    Assertions.assertNull(returnedDto.getTableProperties().get(TableProperties.FORMAT_VERSION));
    TableDtoPrimaryKey key = getPrimaryKey(TABLE_DTO);
    openHouseInternalRepository.deleteById(key);
    Assertions.assertFalse(openHouseInternalRepository.existsById(key));
  }

  @Test
  public void testOpenHouseInvalidClusteringEvolution()
      throws AlreadyExistsException, HistoricPartitionColumnRemovedException,
          InvalidSchemaEvolutionException, RequestValidationFailureException,
          TableCountLimitExceededException, UnsupportedClientOperationException {

    TableDto tableDto =
        openHouseInternalRepository.save(
            TABLE_DTO.toBuilder().tableVersion(INITIAL_TABLE_VERSION).build());

    TableDto changeClusteringColDto =
        tableDto
            .toBuilder()
            .clustering(Arrays.asList(ClusteringColumn.builder().columnName("name").build()))
            .tableVersion(tableDto.getTableLocation())
            .build();

    UnsupportedClientOperationException unsupportedClientOperationException =
        Assertions.assertThrows(
            UnsupportedClientOperationException.class,
            () -> openHouseInternalRepository.save(changeClusteringColDto));
    Assertions.assertEquals(
        "Evolution of table partitioning and clustering columns are not supported, recreate the table with new partition spec.",
        unsupportedClientOperationException.getMessage());

    TableDto removeClusteringDto =
        tableDto.toBuilder().tableVersion(tableDto.getTableLocation()).clustering(null).build();

    unsupportedClientOperationException =
        Assertions.assertThrows(
            UnsupportedClientOperationException.class,
            () -> openHouseInternalRepository.save(removeClusteringDto));
    Assertions.assertEquals(
        "Evolution of table partitioning and clustering columns are not supported, recreate the table with new partition spec.",
        unsupportedClientOperationException.getMessage());

    TableDto addClusteringDto =
        tableDto
            .toBuilder()
            .tableVersion(tableDto.getTableLocation())
            .clustering(
                Streams.concat(
                        Arrays.asList(ClusteringColumn.builder().columnName("count").build())
                            .stream(),
                        TABLE_DTO.getClustering().stream())
                    .collect(Collectors.toList()))
            .build();
    unsupportedClientOperationException =
        Assertions.assertThrows(
            UnsupportedClientOperationException.class,
            () -> openHouseInternalRepository.save(addClusteringDto));
    Assertions.assertEquals(
        "Evolution of table partitioning and clustering columns are not supported, recreate the table with new partition spec.",
        unsupportedClientOperationException.getMessage());

    TableDtoPrimaryKey key = getPrimaryKey(TABLE_DTO);
    openHouseInternalRepository.deleteById(key);
    Assertions.assertFalse(openHouseInternalRepository.existsById(key));
  }

  @Test
  public void testOpenHouseInvalidTimePartitioningEvolution()
      throws AlreadyExistsException, HistoricPartitionColumnRemovedException,
          InvalidSchemaEvolutionException, RequestValidationFailureException,
          TableCountLimitExceededException, UnsupportedClientOperationException {
    TableDto createTableDto = TABLE_DTO.toBuilder().tableVersion(INITIAL_TABLE_VERSION).build();
    TableDto tableDto = openHouseInternalRepository.save(createTableDto);

    TableDto removeTimePartitionCol =
        tableDto
            .toBuilder()
            .timePartitioning(null)
            .tableVersion(tableDto.getTableLocation())
            .build();

    UnsupportedClientOperationException unsupportedClientOperationException =
        Assertions.assertThrows(
            UnsupportedClientOperationException.class,
            () -> openHouseInternalRepository.save(removeTimePartitionCol));
    Assertions.assertEquals(
        "Evolution of table partitioning and clustering columns are not supported, recreate the table with new partition spec.",
        unsupportedClientOperationException.getMessage());

    TableDto differentGranularityTimePartitionCol =
        tableDto
            .toBuilder()
            .timePartitioning(
                TimePartitionSpec.builder()
                    .columnName("timestampCol")
                    .granularity(TimePartitionSpec.Granularity.DAY)
                    .build())
            .tableVersion(tableDto.getTableLocation())
            .build();

    unsupportedClientOperationException =
        Assertions.assertThrows(
            UnsupportedClientOperationException.class,
            () -> openHouseInternalRepository.save(differentGranularityTimePartitionCol));
    Assertions.assertEquals(
        "Evolution of table partitioning and clustering columns are not supported, recreate the table with new partition spec.",
        unsupportedClientOperationException.getMessage());

    TableDtoPrimaryKey key = getPrimaryKey(TABLE_DTO);
    openHouseInternalRepository.deleteById(key);
    Assertions.assertFalse(openHouseInternalRepository.existsById(key));
  }

  @Test
  public void testExistsByIdThatDoesNotExist() {

    Assertions.assertFalse(
        openHouseInternalRepository.existsById(
            TableDtoPrimaryKey.builder().databaseId("not_found").tableId("not_found").build()));

    NullPointerException nullPointerException =
        Assertions.assertThrows(
            NullPointerException.class,
            () -> openHouseInternalRepository.existsById(TableDtoPrimaryKey.builder().build()));
    Assertions.assertEquals(
        "Cannot create a namespace with a null level", nullPointerException.getMessage());
  }

  @Test
  public void testFindAllIds()
      throws AlreadyExistsException, HistoricPartitionColumnRemovedException,
          InvalidSchemaEvolutionException, RequestValidationFailureException,
          TableCountLimitExceededException, UnsupportedClientOperationException {
    openHouseInternalRepository.save(
        TABLE_DTO.toBuilder().tableVersion(INITIAL_TABLE_VERSION).build());
    openHouseInternalRepository.save(
        TABLE_DTO_DIFF_DB.toBuilder().tableVersion(INITIAL_TABLE_VERSION).build());
    Assertions.assertEquals(2, openHouseInternalRepository.findAllIds().size());

    TableDtoPrimaryKey key = getPrimaryKey(TABLE_DTO);
    TableDtoPrimaryKey keyDiffDb = getPrimaryKey(TABLE_DTO_DIFF_DB);
    openHouseInternalRepository.deleteById(key);
    openHouseInternalRepository.deleteById(keyDiffDb);
  }

  @Test
  public void testCreateTableWithReservedProps()
      throws AlreadyExistsException, HistoricPartitionColumnRemovedException,
          InvalidSchemaEvolutionException, RequestValidationFailureException,
          TableCountLimitExceededException, UnsupportedClientOperationException {
    /* The behavior is provided openhouse. properties are ignored */
    final String tblName = "offensiveMap";

    Map<String, String> offensiveMap = new HashMap<>();
    offensiveMap.put("openhouse.tableId", "random");
    offensiveMap.put("openhouse.tableVersion", "random");
    offensiveMap.put("openhouse.tableLocation", "random");
    offensiveMap.put("openhouse.keepReadOnlyProp", "true");
    TableDto offensiveDto =
        TABLE_DTO
            .toBuilder()
            .tableId("offensiveMap")
            .tableProperties(offensiveMap)
            .tableVersion(INITIAL_TABLE_VERSION)
            .build();
    PreservedKeyChecker spyPreservedKeyChecker = Mockito.spy(preservedKeyChecker);
    // Test extending the preservedKeyChecker enables allowlisting of properties during table
    // creation
    Mockito.doReturn(true)
        .when(spyPreservedKeyChecker)
        .allowKeyInCreation(Mockito.eq("openhouse.keepReadOnlyProp"), Mockito.any());
    // Demonstrated the offensive setting doesn't matter.
    TableDto createdDTO = openHouseInternalRepository.save(offensiveDto);
    Assertions.assertEquals(createdDTO.getTableId(), tblName);
    Map<String, String> createdTableProps = createdDTO.getTableProperties();
    // Should not be overridden by the user provided value given that these should be filtered on
    // creation
    Assertions.assertNotEquals(createdTableProps.get("openhouse.tableVersions"), "random");
    Assertions.assertNotEquals(createdTableProps.get("openhouse.tableLocation"), "random");
    Assertions.assertEquals(createdTableProps.get("openhouse.keepReadOnlyProp"), "true");

    TableDtoPrimaryKey primaryKey =
        TableDtoPrimaryKey.builder().tableId(tblName).databaseId(TABLE_DTO.getDatabaseId()).build();

    Map<String, String> updatedTableProps = new HashMap<>();
    updatedTableProps.putAll(createdTableProps);
    updatedTableProps.put("openhouse.keepReadOnlyProp", "false");
    TableDto updatedOffensiveDto =
        TABLE_DTO
            .toBuilder()
            .tableId("offensiveMap")
            .tableProperties(updatedTableProps)
            .tableVersion(createdDTO.getTableLocation())
            .build();
    // Should fail due to updating preserved keys
    UnsupportedClientOperationException e =
        Assertions.assertThrows(
            UnsupportedClientOperationException.class,
            () -> openHouseInternalRepository.save(updatedOffensiveDto));
    Assertions.assertTrue(
        e.getMessage()
            .startsWith(
                "Bad tblproperties provided: Can't add, alter or drop table properties due to the restriction: "
                    + "[table properties starting with `openhouse.` and the `policies` key cannot be modified], diff in existing "
                    + "& provided table properties: {"));

    openHouseInternalRepository.deleteById(primaryKey);
    Assertions.assertFalse(openHouseInternalRepository.existsById(primaryKey));
  }

  @Test
  public void testOpenHouseRepositoryForStagedTable()
      throws AlreadyExistsException, HistoricPartitionColumnRemovedException,
          InvalidSchemaEvolutionException, RequestValidationFailureException,
          TableCountLimitExceededException, UnsupportedClientOperationException {
    TableDto returnedTableDto =
        openHouseInternalRepository.save(TableModelConstants.STAGED_TABLE_DTO);
    Assertions.assertEquals(
        TableModelConstants.STAGED_TABLE_DTO.getTableId(), returnedTableDto.getTableId());
    Assertions.assertEquals(
        TableModelConstants.STAGED_TABLE_DTO.getDatabaseId(), returnedTableDto.getDatabaseId());
    Assertions.assertEquals(
        TableModelConstants.STAGED_TABLE_DTO.getClusterId(), returnedTableDto.getClusterId());
    Assertions.assertNotNull(returnedTableDto.getTableLocation());
    Assertions.assertFalse(returnedTableDto.isStageCreate());

    Optional<TableDto> stagedTableDto =
        openHouseInternalRepository.findById(getPrimaryKey(TableModelConstants.STAGED_TABLE_DTO));
    Assertions.assertFalse(stagedTableDto.isPresent());
  }

  @Test
  public void testMetadataUpdateForDeleted()
      throws AlreadyExistsException, HistoricPartitionColumnRemovedException,
          InvalidSchemaEvolutionException, RequestValidationFailureException,
          TableCountLimitExceededException, UnsupportedClientOperationException {
    /* create the base table */
    TableDto creationDTO = TABLE_DTO.toBuilder().tableVersion(INITIAL_TABLE_VERSION).build();
    TableDto returnDTO = openHouseInternalRepository.save(creationDTO);

    /* prepare tableUpdate */
    Map<String, String> baseProps = new HashMap<>(returnDTO.getTableProperties());
    baseProps.put("action", "update");
    TableDto updateDto =
        returnDTO
            .toBuilder()
            .tableVersion(returnDTO.getTableLocation())
            .tableProperties(baseProps)
            .build();

    /* Using catalog to do update first. */
    TableIdentifier tableIdentifier =
        TableIdentifier.of(creationDTO.getDatabaseId(), creationDTO.getTableId());
    catalog.dropTable(tableIdentifier);

    Assertions.assertThrows(
        RequestValidationFailureException.class, () -> openHouseInternalRepository.save(updateDto));
    Assertions.assertThrows(NoSuchTableException.class, () -> catalog.loadTable(tableIdentifier));
  }

  @Test
  public void testMetadataConcurrentUpdate()
      throws AlreadyExistsException, HistoricPartitionColumnRemovedException,
          InvalidSchemaEvolutionException, RequestValidationFailureException,
          TableCountLimitExceededException, UnsupportedClientOperationException {
    /* create the base table */
    TableDto creationDTO =
        TABLE_DTO
            .toBuilder()
            .tableVersion(INITIAL_TABLE_VERSION)
            .tableType(TableType.PRIMARY_TABLE)
            .build();
    TableDto returnDTO = openHouseInternalRepository.save(creationDTO);

    /* prepare tableUpdate: Two base upon one version but different tblproperties updates are baked in. */
    Map<String, String> baseProps = new HashMap<>(returnDTO.getTableProperties());
    baseProps.put("action", "update");
    TableDto updateDtoSuccess =
        returnDTO
            .toBuilder()
            .tableVersion(returnDTO.getTableLocation())
            .tableProperties(baseProps)
            .build();

    Map<String, String> basePropsFail = new HashMap<>(returnDTO.getTableProperties());
    basePropsFail.put("action", "fail");
    TableDto updateDtoFail =
        returnDTO
            .toBuilder()
            .tableVersion(returnDTO.getTableLocation())
            .tableProperties(basePropsFail)
            .build();

    Assertions.assertDoesNotThrow(() -> openHouseInternalRepository.save(updateDtoSuccess));
    /* Throwing {@link CommitFailedException} in repository level, caught in service level and converted to {@link EntityConcurrentModificationException} */
    Assertions.assertThrows(
        CommitFailedException.class, () -> openHouseInternalRepository.save(updateDtoFail));
    Assertions.assertDoesNotThrow(
        () ->
            openHouseInternalRepository.deleteById(
                TableDtoPrimaryKey.builder()
                    .tableId(updateDtoSuccess.getTableId())
                    .databaseId(updateDtoSuccess.getDatabaseId())
                    .build()));
  }

  @Test
  public void testCreateTableWithTableTypeProperty()
      throws AlreadyExistsException, HistoricPartitionColumnRemovedException,
          InvalidSchemaEvolutionException, RequestValidationFailureException,
          TableCountLimitExceededException, UnsupportedClientOperationException {
    for (TableType tableType : TableType.values()) {
      final String tblName = String.format("%s_%s", "tableWithType", tableType);
      TableDto tableTypeDTO =
          TABLE_DTO
              .toBuilder()
              .tableId(tblName)
              .tableType(tableType)
              .tableVersion(INITIAL_TABLE_VERSION)
              .build();

      TableDto createdDTO = openHouseInternalRepository.save(tableTypeDTO);
      Assertions.assertEquals(createdDTO.getTableId(), tblName);
      Assertions.assertEquals(createdDTO.getTableType(), tableType);

      TableDtoPrimaryKey primaryKey =
          TableDtoPrimaryKey.builder()
              .tableId(tblName)
              .databaseId(TABLE_DTO.getDatabaseId())
              .build();
      openHouseInternalRepository.deleteById(primaryKey);
      Assertions.assertFalse(openHouseInternalRepository.existsById(primaryKey));
    }
  }

  @Test
  void testSchemaEvolutionBasic()
      throws AlreadyExistsException, HistoricPartitionColumnRemovedException,
          InvalidSchemaEvolutionException, RequestValidationFailureException,
          TableCountLimitExceededException, UnsupportedClientOperationException {
    Schema oldSchema =
        new Schema(
            required(1, "name", Types.StringType.get()),
            required(2, "count", Types.LongType.get()));
    Schema newSchema = new Schema(required(1, "name", Types.StringType.get()));

    TableDto createDto =
        TABLE_DTO
            .toBuilder()
            .schema(SchemaParser.toJson(oldSchema, false))
            .timePartitioning(null)
            .clustering(null)
            .tableVersion(INITIAL_TABLE_VERSION)
            .build();

    openHouseInternalRepository.save(createDto);
    Table table =
        catalog.loadTable(TableIdentifier.of(TABLE_DTO.getDatabaseId(), TABLE_DTO.getTableId()));
    UpdateSchema update = table.newTransaction().updateSchema().unionByNameWith(newSchema);

    Assertions.assertThrows(
        InvalidSchemaEvolutionException.class,
        () -> validator.validateWriteSchema(oldSchema, newSchema, createDto.getTableUri()));
    TableDtoPrimaryKey primaryKey = getPrimaryKey(TABLE_DTO);
    openHouseInternalRepository.deleteById(primaryKey);
    Assertions.assertFalse(openHouseInternalRepository.existsById(primaryKey));
  }

  @Test
  void testColumnRenameIsRejectedNotSilentlyDropped()
      throws AlreadyExistsException, HistoricPartitionColumnRemovedException,
          InvalidSchemaEvolutionException, RequestValidationFailureException,
          TableCountLimitExceededException, UnsupportedClientOperationException {
    // Regression guard: renaming a column (same field id, genuinely different name) must be
    // rejected loudly through save(), not silently reverted to the old name and dropped as a no-op.
    // The casing normalizer previously rewrote the new name back to the old one, so the schemas
    // compared equal and validation was skipped.
    Schema oldSchema =
        new Schema(
            required(1, "id", Types.StringType.get()), required(2, "count", Types.LongType.get()));
    Schema renamedSchema =
        new Schema(
            required(1, "user_id", Types.StringType.get()), // id=1 renamed: id -> user_id
            required(2, "count", Types.LongType.get()));

    TableDto createDto =
        TABLE_DTO
            .toBuilder()
            .schema(SchemaParser.toJson(oldSchema, false))
            .timePartitioning(null)
            .clustering(null)
            .tableVersion(INITIAL_TABLE_VERSION)
            .build();
    TableDto createdDto = openHouseInternalRepository.save(createDto);

    TableDto renameDto =
        createdDto
            .toBuilder()
            .schema(SchemaParser.toJson(renamedSchema, false))
            .tableVersion(createdDto.getTableLocation())
            .build();

    InvalidSchemaEvolutionException thrown =
        Assertions.assertThrows(
            InvalidSchemaEvolutionException.class,
            () -> openHouseInternalRepository.save(renameDto));
    // Validate the *specific* failure: the rename is detected because the old column "id" is no
    // longer present in the new schema (it was renamed to "user_id"), not some generic error.
    Assertions.assertTrue(
        thrown.getMessage().contains("Column[id] not found in newSchema"),
        "expected the missing-renamed-column error, got: " + thrown.getMessage());

    TableDtoPrimaryKey primaryKey = getPrimaryKey(TABLE_DTO);
    openHouseInternalRepository.deleteById(primaryKey);
    Assertions.assertFalse(openHouseInternalRepository.existsById(primaryKey));
  }

  @Test
  void testSchemaEvolutionWithMismatchedFieldId() {
    Schema oldSchema =
        new Schema(
            required(1, "name", Types.StringType.get()),
            required(2, "count", Types.LongType.get()));

    // negative case: Id being different
    Schema newSchema =
        new Schema(
            required(2, "name", Types.StringType.get()),
            required(1, "count", Types.LongType.get()));

    Assertions.assertThrows(
        InvalidSchemaEvolutionException.class,
        () -> validator.validateWriteSchema(oldSchema, newSchema, "random_uri"));
  }

  @Test
  void testSchemaEvolutionStruct()
      throws AlreadyExistsException, HistoricPartitionColumnRemovedException,
          InvalidSchemaEvolutionException, RequestValidationFailureException,
          TableCountLimitExceededException, UnsupportedClientOperationException {
    Types.StructType leafStructType1 =
        Types.StructType.of(
            optional(1, "leafLongCol", Types.LongType.get()),
            optional(2, "leafDoubleCol", Types.DoubleType.get()));
    Types.StructType nestedStructType1 =
        Types.StructType.of(required(3, "leafStructCol", leafStructType1));
    Schema oldSchema = new Schema(required(4, "nestedStructCol", nestedStructType1));
    Types.StructType leafStructType2 =
        Types.StructType.of(optional(1, "leafLongCol", Types.LongType.get()));
    Types.StructType nestedStructType2 =
        Types.StructType.of(required(3, "leafStructCol", leafStructType2));
    Schema newSchema = new Schema(required(4, "nestedStructCol", nestedStructType2));

    TableDto createDto =
        TABLE_DTO
            .toBuilder()
            .schema(SchemaParser.toJson(oldSchema, false))
            .timePartitioning(null)
            .clustering(null)
            .tableVersion(INITIAL_TABLE_VERSION)
            .build();

    openHouseInternalRepository.save(createDto);
    Table table =
        catalog.loadTable(TableIdentifier.of(TABLE_DTO.getDatabaseId(), TABLE_DTO.getTableId()));
    UpdateSchema update = table.newTransaction().updateSchema().unionByNameWith(newSchema);

    Assertions.assertThrows(
        InvalidSchemaEvolutionException.class,
        () -> validator.validateWriteSchema(oldSchema, newSchema, createDto.getTableUri()));
    TableDtoPrimaryKey primaryKey = getPrimaryKey(TABLE_DTO);
    openHouseInternalRepository.deleteById(primaryKey);
    Assertions.assertFalse(openHouseInternalRepository.existsById(primaryKey));
  }

  @Test
  void testSchemaEvolutionList()
      throws AlreadyExistsException, HistoricPartitionColumnRemovedException,
          InvalidSchemaEvolutionException, RequestValidationFailureException,
          TableCountLimitExceededException, UnsupportedClientOperationException {
    Types.StructType leafStructType1 =
        Types.StructType.of(
            optional(1, "leafLongCol", Types.LongType.get()),
            optional(2, "leafDoubleCol", Types.DoubleType.get()));
    Types.ListType nestedListType1 = Types.ListType.ofRequired(3, leafStructType1);
    Schema oldSchema = new Schema(required(4, "nestedListCol", nestedListType1));

    Types.StructType leafStructType2 =
        Types.StructType.of(optional(1, "leafLongCol", Types.LongType.get()));
    Types.ListType nestedListType2 = Types.ListType.ofRequired(3, leafStructType2);
    Schema newSchema = new Schema(required(4, "nestedListCol", nestedListType2));

    TableDto createDto =
        TABLE_DTO
            .toBuilder()
            .schema(SchemaParser.toJson(oldSchema, false))
            .timePartitioning(null)
            .clustering(null)
            .tableVersion(INITIAL_TABLE_VERSION)
            .build();

    openHouseInternalRepository.save(createDto);
    Table table =
        catalog.loadTable(TableIdentifier.of(TABLE_DTO.getDatabaseId(), TABLE_DTO.getTableId()));
    UpdateSchema update = table.newTransaction().updateSchema().unionByNameWith(newSchema);

    Assertions.assertThrows(
        InvalidSchemaEvolutionException.class,
        () -> validator.validateWriteSchema(oldSchema, newSchema, createDto.getTableUri()));
    TableDtoPrimaryKey primaryKey = getPrimaryKey(TABLE_DTO);
    openHouseInternalRepository.deleteById(primaryKey);
    Assertions.assertFalse(openHouseInternalRepository.existsById(primaryKey));
  }

  @Test
  void testSchemaEvolutionMap()
      throws AlreadyExistsException, HistoricPartitionColumnRemovedException,
          InvalidSchemaEvolutionException, RequestValidationFailureException,
          TableCountLimitExceededException, UnsupportedClientOperationException {
    Types.StructType leafStructType1 =
        Types.StructType.of(
            optional(1, "leafLongCol", Types.LongType.get()),
            optional(2, "leafDoubleCol", Types.DoubleType.get()));
    Types.MapType nestedMapType1 =
        Types.MapType.ofRequired(3, 4, Types.StringType.get(), leafStructType1);

    Types.StructType nestedStructType1 =
        Types.StructType.of(optional(5, "nestMapCol", nestedMapType1));
    Types.MapType nested2MapType1 =
        Types.MapType.ofRequired(6, 7, Types.StringType.get(), nestedStructType1);

    Schema oldSchema = new Schema(required(8, "nested2MapCol", nested2MapType1));

    Types.StructType leafStructType2 =
        Types.StructType.of(optional(1, "leafLongCol", Types.LongType.get()));
    Types.MapType nestedMapType2 =
        Types.MapType.ofRequired(3, 4, Types.StringType.get(), leafStructType2);

    Types.StructType nested2StructType2 =
        Types.StructType.of(optional(5, "nestMapCol", nestedMapType2));
    Types.MapType nested2MapType2 =
        Types.MapType.ofRequired(6, 7, Types.StringType.get(), nested2StructType2);

    Schema newSchema = new Schema(required(8, "nested2MapCol", nested2MapType2));

    TableDto createDto =
        TABLE_DTO
            .toBuilder()
            .schema(SchemaParser.toJson(oldSchema, false))
            .timePartitioning(null)
            .clustering(null)
            .tableVersion(INITIAL_TABLE_VERSION)
            .build();

    openHouseInternalRepository.save(createDto);
    Table table =
        catalog.loadTable(TableIdentifier.of(TABLE_DTO.getDatabaseId(), TABLE_DTO.getTableId()));

    UpdateSchema update = table.newTransaction().updateSchema().unionByNameWith(newSchema);
    Assertions.assertThrows(
        InvalidSchemaEvolutionException.class,
        () -> validator.validateWriteSchema(oldSchema, newSchema, createDto.getTableUri()));
    TableDtoPrimaryKey primaryKey = getPrimaryKey(TABLE_DTO);
    openHouseInternalRepository.deleteById(primaryKey);
    Assertions.assertFalse(openHouseInternalRepository.existsById(primaryKey));
  }

  @Test
  void testReplicationFlowForPutSnapshots()
      throws AlreadyExistsException, HistoricPartitionColumnRemovedException,
          InvalidSchemaEvolutionException, RequestValidationFailureException,
          TableCountLimitExceededException, UnsupportedClientOperationException {
    /* The openhouse. properties are ignored and are not validate if request is coming from replication flow */
    final String tblName = "replicaTable";
    final String replicaClusterId = "srcCluster";
    final String primaryClusterId = "destCluster";
    // existing table is of type replica_table
    Map<String, String> existingTblMap = new HashMap<>();
    existingTblMap.put("openhouse.tableType", TableType.REPLICA_TABLE.toString());
    existingTblMap.put("openhouse.clusterId", replicaClusterId);
    existingTblMap.put("openhouse.tableUri", "replicaClusterURI");
    existingTblMap.put("policies", SHARED_TABLE_POLICIES.toString());

    TableDto tableDto =
        TABLE_DTO
            .toBuilder()
            .tableId(tblName)
            .clusterId(replicaClusterId)
            .tableVersion(INITIAL_TABLE_VERSION)
            .tableType(TableType.REPLICA_TABLE)
            .tableProperties(existingTblMap)
            .policies(SHARED_TABLE_POLICIES)
            .build();

    TableDto savedTblDto = openHouseInternalRepository.save(tableDto);
    Assertions.assertNull(savedTblDto.getPolicies().getReplication());

    Map<String, String> destTblMap = new HashMap<>();
    destTblMap.put("openhouse.tableType", TableType.PRIMARY_TABLE.toString());
    destTblMap.put("openhouse.clusterId", primaryClusterId);
    destTblMap.put("openhouse.tableUri", "primaryClusterURI");
    destTblMap.put("policies", TABLE_POLICIES.toString());

    TableDto newRequestTblDto =
        savedTblDto
            .toBuilder()
            .tableId(tblName)
            .clusterId(primaryClusterId)
            .tableType(TableType.PRIMARY_TABLE)
            .tableVersion(savedTblDto.getTableLocation())
            .tableProperties(destTblMap)
            .policies(TABLE_POLICIES)
            .build();
    // Demonstrated that the replica table updates are not blocked with table properties from
    // primary table
    TableDto newTblDTO = openHouseInternalRepository.save(newRequestTblDto);
    Assertions.assertEquals(newTblDTO.getTableId(), tblName);
    Assertions.assertEquals(newTblDTO.getTableType(), TableType.REPLICA_TABLE);
    Assertions.assertEquals(newTblDTO.getClusterId(), replicaClusterId);
    // assert that replication configs are copied as part of policies copy
    Assertions.assertEquals(
        newTblDTO.getPolicies().getReplication().getConfig().get(0).getDestination(), "CLUSTER1");

    TableDtoPrimaryKey primaryKey =
        TableDtoPrimaryKey.builder().tableId(tblName).databaseId(TABLE_DTO.getDatabaseId()).build();
    openHouseInternalRepository.deleteById(primaryKey);
    Assertions.assertFalse(openHouseInternalRepository.existsById(primaryKey));
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        CatalogConstants.REPLICA_SCHEMAS_KEY,
        CatalogConstants.REPLICA_CURRENT_SCHEMA_ID_KEY
      })
  void testUserCannotSetReplicaSchemaProperties(String property)
      throws AlreadyExistsException, HistoricPartitionColumnRemovedException,
          InvalidSchemaEvolutionException, RequestValidationFailureException,
          TableCountLimitExceededException, UnsupportedClientOperationException {
    TableDto created =
        openHouseInternalRepository.save(
            TABLE_DTO
                .toBuilder()
                .tableId("reservedReplicaSchemaProperties")
                .tableVersion(INITIAL_TABLE_VERSION)
                .build());
    try {
      Map<String, String> properties = new HashMap<>(created.getTableProperties());
      properties.put(property, CatalogConstants.REPLICA_SCHEMAS_KEY.equals(property) ? "[]" : "0");
      TableDto update =
          created
              .toBuilder()
              .tableVersion(created.getTableLocation())
              .tableProperties(properties)
              .build();
      UnsupportedClientOperationException e =
          Assertions.assertThrows(
              UnsupportedClientOperationException.class,
              () -> openHouseInternalRepository.save(update));
      Assertions.assertTrue(e.getMessage().contains("Can't add, alter or drop table properties"));
    } finally {
      openHouseInternalRepository.deleteById(getPrimaryKey(created));
    }
  }

  @Test
  void testReplicaSyncKeepsSourceSchemaIds()
      throws AlreadyExistsException, HistoricPartitionColumnRemovedException,
          InvalidSchemaEvolutionException, RequestValidationFailureException,
          TableCountLimitExceededException, UnsupportedClientOperationException {
    final String tblName = "replicaSchemaHistory";
    Schema s0 = new Schema(0, Arrays.asList(required(1, "id", Types.StringType.get())));
    Schema s1 =
        new Schema(
            1,
            Arrays.asList(
                required(1, "id", Types.StringType.get()),
                optional(2, "a", Types.StringType.get())));
    Schema s2 =
        new Schema(
            2,
            Arrays.asList(
                required(1, "id", Types.StringType.get()),
                optional(2, "a", Types.StringType.get()),
                optional(3, "b", Types.StringType.get())));
    Map<String, String> replicaProps = new HashMap<>();
    replicaProps.put("openhouse.tableType", TableType.REPLICA_TABLE.toString());
    replicaProps.put("openhouse.clusterId", "replicaCluster");
    TableDto replica =
        openHouseInternalRepository.save(
            TABLE_DTO
                .toBuilder()
                .tableId(tblName)
                .clusterId("replicaCluster")
                .tableVersion(INITIAL_TABLE_VERSION)
                .tableType(TableType.REPLICA_TABLE)
                .tableProperties(replicaProps)
                .schema(SchemaParser.toJson(s0, false))
                .timePartitioning(null)
                .clustering(null)
                .build());

    Map<String, String> sourceProps = new HashMap<>();
    sourceProps.put("openhouse.tableType", TableType.PRIMARY_TABLE.toString());
    sourceProps.put("openhouse.clusterId", "sourceCluster");
    TableDto sync =
        replica
            .toBuilder()
            .clusterId("sourceCluster")
            .tableType(TableType.PRIMARY_TABLE)
            .tableProperties(sourceProps)
            .build();
    // Two source evolutions since the last sync arrive in one commit and keep their schema-ids.
    replica =
        openHouseInternalRepository.save(
            sync.toBuilder()
                .tableVersion(replica.getTableLocation())
                .schema(SchemaParser.toJson(s2, false))
                .newIntermediateSchemas(
                    Arrays.asList(SchemaParser.toJson(s1, false), SchemaParser.toJson(s2, false)))
                .build());
    TableIdentifier tableIdentifier = TableIdentifier.of(TABLE_DTO.getDatabaseId(), tblName);
    Table table = catalog.loadTable(tableIdentifier);
    Assertions.assertEquals(
        Arrays.asList(0, 1, 2),
        table.schemas().keySet().stream().sorted().collect(Collectors.toList()));
    Assertions.assertTrue(table.schemas().get(1).sameSchema(s1));
    Assertions.assertEquals(2, table.schema().schemaId());
    Assertions.assertFalse(table.properties().containsKey(CatalogConstants.REPLICA_SCHEMAS_KEY));
    Assertions.assertFalse(
        table.properties().containsKey(CatalogConstants.REPLICA_CURRENT_SCHEMA_ID_KEY));

    // The source made schema 1 current again: no evolution check rejects the dropped column.
    replica =
        openHouseInternalRepository.save(
            sync.toBuilder()
                .tableVersion(replica.getTableLocation())
                .schema(SchemaParser.toJson(s1, false))
                .build());
    table = catalog.loadTable(tableIdentifier);
    Assertions.assertEquals(1, table.schema().schemaId());
    Assertions.assertEquals(3, table.schemas().size());

    // A schema-id that skips the replica's next one means the histories diverged.
    Schema s4 = new Schema(4, s2.columns());
    TableDto diverged =
        sync.toBuilder()
            .tableVersion(replica.getTableLocation())
            .schema(SchemaParser.toJson(s4, false))
            .build();
    CommitRejectedException e =
        Assertions.assertThrows(
            CommitRejectedException.class, () -> openHouseInternalRepository.save(diverged));
    Assertions.assertTrue(e.getMessage().contains(ReplicaSchemaHistory.DIVERGED));

    openHouseInternalRepository.deleteById(
        TableDtoPrimaryKey.builder()
            .tableId(tblName)
            .databaseId(TABLE_DTO.getDatabaseId())
            .build());
  }

  @Test
  public void testRenameTableMetadataUpdate()
      throws AlreadyExistsException, HistoricPartitionColumnRemovedException,
          InvalidSchemaEvolutionException, RequestValidationFailureException,
          TableCountLimitExceededException, UnsupportedClientOperationException {
    /* create the base table */
    TableDto createdDTO = TABLE_DTO.toBuilder().tableVersion(INITIAL_TABLE_VERSION).build();
    openHouseInternalRepository.save(createdDTO);
    /* Using catalog to do update first. */
    TableIdentifier fromTableIdentifier =
        TableIdentifier.of(createdDTO.getDatabaseId(), createdDTO.getTableId());
    TableIdentifier toTableIdentifier =
        TableIdentifier.of(createdDTO.getDatabaseId(), createdDTO.getTableId() + "_renamed");
    catalog.renameTable(fromTableIdentifier, toTableIdentifier);

    Assertions.assertTrue(
        openHouseInternalRepository
            .findById(
                TableDtoPrimaryKey.builder()
                    .databaseId(toTableIdentifier.namespace().toString())
                    .tableId(toTableIdentifier.name())
                    .build())
            .isPresent());

    Assertions.assertFalse(
        openHouseInternalRepository
            .findById(
                TableDtoPrimaryKey.builder()
                    .databaseId(fromTableIdentifier.namespace().toString())
                    .tableId(fromTableIdentifier.name())
                    .build())
            .isPresent());
  }

  @Test
  public void testRenameTablePreserveExistingCase()
      throws AlreadyExistsException, HistoricPartitionColumnRemovedException,
          InvalidSchemaEvolutionException, RequestValidationFailureException,
          TableCountLimitExceededException, UnsupportedClientOperationException {
    /* create the base table */
    TableDto createdDTO = TABLE_DTO.toBuilder().tableVersion(INITIAL_TABLE_VERSION).build();
    openHouseInternalRepository.save(createdDTO);

    // Rename using upper case DB name
    TableIdentifier fromTableIdentifier =
        TableIdentifier.of(createdDTO.getDatabaseId(), createdDTO.getTableId());
    TableIdentifier toTableIdentifier =
        TableIdentifier.of(
            createdDTO.getDatabaseId().toUpperCase(), createdDTO.getTableId() + "_renamed");
    catalog.renameTable(fromTableIdentifier, toTableIdentifier);

    // Search with original casing on database
    Optional<TableDto> renamedTable =
        openHouseInternalRepository.findById(
            TableDtoPrimaryKey.builder()
                .databaseId(fromTableIdentifier.namespace().toString())
                .tableId(toTableIdentifier.name())
                .build());

    Assertions.assertTrue(renamedTable.isPresent());

    // Validate metadata is storing the preserved case
    Assertions.assertEquals(renamedTable.get().getDatabaseId(), "d1");
    Assertions.assertEquals(
        renamedTable.get().getTableProperties().get("openhouse.databaseId"), "d1");
    Assertions.assertEquals(
        renamedTable.get().getTableProperties().get("openhouse.tableUri"),
        "local-cluster.d1.t1_renamed");

    // Leaving d1.t1_renamed behind would leak into other tests in this class, which share one
    // Spring context.
    openHouseInternalRepository.deleteById(
        TableDtoPrimaryKey.builder().databaseId("d1").tableId("t1_renamed").build());
  }

  @Test
  public void testDefaultFileFormatWithFeatureToggle()
      throws AlreadyExistsException, HistoricPartitionColumnRemovedException,
          InvalidSchemaEvolutionException, RequestValidationFailureException,
          TableCountLimitExceededException, UnsupportedClientOperationException {
    final String ENABLE_DEFAULT_FILE_FORMAT = "enableDefaultFileFormat";
    final String CLUSTER_DEFAULT_FORMAT = "orc"; // This should match the cluster default
    final String USER_PROVIDED_FORMAT = "parquet";

    // Scenario 1: DB does NOT have toggle enabled, user provides DEFAULT_FILE_FORMAT
    // Expected: User's value should be ignored, cluster default should be used
    Map<String, String> userPropsWithFormat = new HashMap<>();
    userPropsWithFormat.put(TableProperties.DEFAULT_FILE_FORMAT, USER_PROVIDED_FORMAT);

    TableDto tableDto1 =
        TABLE_DTO
            .toBuilder()
            .tableId("test_toggle_disabled")
            .tableVersion(INITIAL_TABLE_VERSION)
            .tableProperties(userPropsWithFormat)
            .build();

    PreservedKeyChecker targetPreservedKeyChecker =
        AopTestUtils.getUltimateTargetObject(preservedKeyChecker);

    // Mock the preservedKeyChecker to simulate toggle disabled (don't allow user override)
    Mockito.doReturn(true)
        .when(targetPreservedKeyChecker)
        .isKeyPreservedForTable(Mockito.eq(TableProperties.DEFAULT_FILE_FORMAT), Mockito.any());
    Mockito.doReturn(false)
        .when(targetPreservedKeyChecker)
        .allowKeyInCreation(Mockito.eq(TableProperties.DEFAULT_FILE_FORMAT), Mockito.any());

    TableDto createdDto1 = openHouseInternalRepository.save(tableDto1);

    // Should use cluster default, not user provided value
    Assertions.assertEquals(
        CLUSTER_DEFAULT_FORMAT.toLowerCase(),
        createdDto1.getTableProperties().get(TableProperties.DEFAULT_FILE_FORMAT).toLowerCase());

    // Scenario 2: DB DOES have toggle enabled, user provides DEFAULT_FILE_FORMAT
    // Expected: User's value should override cluster default
    TableDto tableDto2 =
        TABLE_DTO
            .toBuilder()
            .tableId("test_toggle_enabled")
            .tableVersion(INITIAL_TABLE_VERSION)
            .tableProperties(userPropsWithFormat)
            .build();

    // Mock the preservedKeyChecker to simulate toggle enabled (allow user override)
    Mockito.doReturn(false)
        .when(targetPreservedKeyChecker)
        .isKeyPreservedForTable(Mockito.eq(TableProperties.DEFAULT_FILE_FORMAT), Mockito.any());

    TableDto createdDto2 = openHouseInternalRepository.save(tableDto2);

    // Should use user provided value when toggle is enabled
    Assertions.assertEquals(
        USER_PROVIDED_FORMAT,
        createdDto2.getTableProperties().get(TableProperties.DEFAULT_FILE_FORMAT));

    // Scenario 3: User does not provide DEFAULT_FILE_FORMAT at all
    // Expected: Cluster default should be used regardless of toggle state
    Map<String, String> userPropsWithoutFormat = new HashMap<>();
    userPropsWithoutFormat.put("someOtherProperty", "someValue");

    TableDto tableDto3 =
        TABLE_DTO
            .toBuilder()
            .tableId("test_no_format_provided")
            .tableVersion(INITIAL_TABLE_VERSION)
            .tableProperties(userPropsWithoutFormat)
            .build();

    TableDto createdDto3 = openHouseInternalRepository.save(tableDto3);

    // Should use cluster default when no value provided
    Assertions.assertEquals(
        CLUSTER_DEFAULT_FORMAT.toLowerCase(),
        createdDto3.getTableProperties().get(TableProperties.DEFAULT_FILE_FORMAT).toLowerCase());

    // Clean up test tables
    TableDtoPrimaryKey key1 =
        TableDtoPrimaryKey.builder()
            .tableId("test_toggle_disabled")
            .databaseId(TABLE_DTO.getDatabaseId())
            .build();
    TableDtoPrimaryKey key2 =
        TableDtoPrimaryKey.builder()
            .tableId("test_toggle_enabled")
            .databaseId(TABLE_DTO.getDatabaseId())
            .build();
    TableDtoPrimaryKey key3 =
        TableDtoPrimaryKey.builder()
            .tableId("test_no_format_provided")
            .databaseId(TABLE_DTO.getDatabaseId())
            .build();

    openHouseInternalRepository.deleteById(key1);
    openHouseInternalRepository.deleteById(key2);
    openHouseInternalRepository.deleteById(key3);

    Assertions.assertFalse(openHouseInternalRepository.existsById(key1));
    Assertions.assertFalse(openHouseInternalRepository.existsById(key2));
    Assertions.assertFalse(openHouseInternalRepository.existsById(key3));
  }

  // ===== Case-insensitive write normalization =====

  @Test
  void testCaseInsensitiveWrite_succeeds_andPreservesTableCasing()
      throws AlreadyExistsException, HistoricPartitionColumnRemovedException,
          InvalidSchemaEvolutionException, RequestValidationFailureException,
          TableCountLimitExceededException, UnsupportedClientOperationException {
    // Table is created with uppercase column name "ID".
    // A subsequent save with lowercase "id" (same field id) should succeed and leave
    // the stored schema using the original "ID" casing.
    Schema tableSchema =
        new Schema(
            required(1, "ID", Types.StringType.get()), optional(2, "value", Types.LongType.get()));

    TableDto createDto =
        TABLE_DTO
            .toBuilder()
            .tableId("case_insensitive_write_test")
            .schema(SchemaParser.toJson(tableSchema, false))
            .timePartitioning(null)
            .clustering(null)
            .tableVersion(INITIAL_TABLE_VERSION)
            .build();

    TableDto savedDto = openHouseInternalRepository.save(createDto);

    // Writer submits schema with lowercase "id" (same field id=1) — simulates a case-insensitive
    // Spark/Trino write that sends column names in a different casing than the table.
    Schema writeSchema =
        new Schema(
            required(1, "id", Types.StringType.get()), optional(2, "value", Types.LongType.get()));

    TableDto updateDto =
        savedDto
            .toBuilder()
            .schema(SchemaParser.toJson(writeSchema, false))
            .tableVersion(savedDto.getTableLocation())
            .build();

    // Save should succeed without throwing InvalidSchemaEvolutionException
    TableDto updatedDto =
        Assertions.assertDoesNotThrow(
            () -> openHouseInternalRepository.save(updateDto),
            "save() with differently-cased column names should succeed");

    // The stored schema must preserve the original table casing ("ID", not "id")
    Schema storedSchema = SchemaParser.fromJson(updatedDto.getSchema());
    Assertions.assertEquals(
        "ID",
        storedSchema.findField(1).name(),
        "Table casing must be preserved after a case-insensitive write");

    TableDtoPrimaryKey primaryKey =
        TableDtoPrimaryKey.builder()
            .tableId("case_insensitive_write_test")
            .databaseId(TABLE_DTO.getDatabaseId())
            .build();
    openHouseInternalRepository.deleteById(primaryKey);
    Assertions.assertFalse(openHouseInternalRepository.existsById(primaryKey));
  }

  @Test
  void testCaseInsensitiveWrite_blockedForCaseDuplicateTable()
      throws AlreadyExistsException, HistoricPartitionColumnRemovedException,
          InvalidSchemaEvolutionException, RequestValidationFailureException,
          TableCountLimitExceededException, UnsupportedClientOperationException {
    // A table with case-duplicate columns (both "id" and "ID") must NOT apply normalization.
    // A write with mismatched casing on such a table should still throw.
    Schema tableSchema =
        new Schema(
            required(1, "id", Types.StringType.get()), optional(2, "ID", Types.StringType.get()));

    TableDto createDto =
        TABLE_DTO
            .toBuilder()
            .tableId("case_duplicate_write_test")
            .schema(SchemaParser.toJson(tableSchema, false))
            .timePartitioning(null)
            .clustering(null)
            .tableVersion(INITIAL_TABLE_VERSION)
            .build();

    TableDto savedDto = openHouseInternalRepository.save(createDto);

    // Writer sends "Id" for field id=1 (table has "id") — casing mismatch on a case-dup table
    Schema writeSchema =
        new Schema(
            required(1, "Id", Types.StringType.get()), optional(2, "ID", Types.StringType.get()));

    TableDto updateDto =
        savedDto
            .toBuilder()
            .schema(SchemaParser.toJson(writeSchema, false))
            .tableVersion(savedDto.getTableLocation())
            .build();

    Assertions.assertThrows(
        InvalidSchemaEvolutionException.class,
        () -> openHouseInternalRepository.save(updateDto),
        "save() with mismatched casing on a case-duplicate table must throw");

    TableDtoPrimaryKey primaryKey =
        TableDtoPrimaryKey.builder()
            .tableId("case_duplicate_write_test")
            .databaseId(TABLE_DTO.getDatabaseId())
            .build();
    openHouseInternalRepository.deleteById(primaryKey);
    Assertions.assertFalse(openHouseInternalRepository.existsById(primaryKey));
  }

  @Test
  void testCaseInsensitiveWrite_succeedsWithColumnAddition_andPreservesTableCasing()
      throws AlreadyExistsException, HistoricPartitionColumnRemovedException,
          InvalidSchemaEvolutionException, RequestValidationFailureException,
          TableCountLimitExceededException, UnsupportedClientOperationException {
    // Path B: writer has wrong casing on an existing column AND adds a new column.
    // Normalization must fix the existing column casing first; then validateWriteSchema
    // sees a valid evolution (existing IDs intact, new column appended) and must accept it.
    Schema tableSchema =
        new Schema(
            required(1, "ID", Types.StringType.get()), optional(2, "value", Types.LongType.get()));

    TableDto createDto =
        TABLE_DTO
            .toBuilder()
            .tableId("case_insensitive_evolution_test")
            .schema(SchemaParser.toJson(tableSchema, false))
            .timePartitioning(null)
            .clustering(null)
            .tableVersion(INITIAL_TABLE_VERSION)
            .build();

    TableDto savedDto = openHouseInternalRepository.save(createDto);

    // Writer submits wrong casing on "ID" (sends "id") and also adds new column "new_col" (id=3).
    Schema writeSchema =
        new Schema(
            required(1, "id", Types.StringType.get()),
            optional(2, "value", Types.LongType.get()),
            optional(3, "new_col", Types.LongType.get()));

    TableDto updateDto =
        savedDto
            .toBuilder()
            .schema(SchemaParser.toJson(writeSchema, false))
            .tableVersion(savedDto.getTableLocation())
            .build();

    // After normalization "id" → "ID", sameSchema is false (new_col added), so
    // validateWriteSchema is invoked and must accept the valid column addition.
    TableDto updatedDto =
        Assertions.assertDoesNotThrow(
            () -> openHouseInternalRepository.save(updateDto),
            "save() with casing mismatch + new column should succeed");

    Schema storedSchema = SchemaParser.fromJson(updatedDto.getSchema());
    Assertions.assertEquals(
        "ID", storedSchema.findField(1).name(), "Existing column casing must be preserved");
    Assertions.assertNotNull(
        storedSchema.findField(3), "New column must be present in stored schema");

    TableDtoPrimaryKey primaryKey =
        TableDtoPrimaryKey.builder()
            .tableId("case_insensitive_evolution_test")
            .databaseId(TABLE_DTO.getDatabaseId())
            .build();
    openHouseInternalRepository.deleteById(primaryKey);
    Assertions.assertFalse(openHouseInternalRepository.existsById(primaryKey));
  }

  @Test
  void testCaseInsensitiveWrite_caseDuplicateTable_succeedsWithExactCasing()
      throws AlreadyExistsException, HistoricPartitionColumnRemovedException,
          InvalidSchemaEvolutionException, RequestValidationFailureException,
          TableCountLimitExceededException, UnsupportedClientOperationException {
    // Path D: table has case-duplicate columns — normalization guard skips normalization.
    // A write with exactly matching casing must still succeed (sameSchema = true).
    // This verifies the guard does not break legitimate writes to legacy case-duplicate tables.
    Schema tableSchema =
        new Schema(
            required(1, "id", Types.StringType.get()), optional(2, "ID", Types.StringType.get()));

    TableDto createDto =
        TABLE_DTO
            .toBuilder()
            .tableId("case_duplicate_exact_write_test")
            .schema(SchemaParser.toJson(tableSchema, false))
            .timePartitioning(null)
            .clustering(null)
            .tableVersion(INITIAL_TABLE_VERSION)
            .build();

    TableDto savedDto = openHouseInternalRepository.save(createDto);

    // Write with exact same casing as the table — normalization is skipped but sameSchema = true.
    Schema writeSchema =
        new Schema(
            required(1, "id", Types.StringType.get()), optional(2, "ID", Types.StringType.get()));

    TableDto updateDto =
        savedDto
            .toBuilder()
            .schema(SchemaParser.toJson(writeSchema, false))
            .tableVersion(savedDto.getTableLocation())
            .build();

    Assertions.assertDoesNotThrow(
        () -> openHouseInternalRepository.save(updateDto),
        "save() with exact casing on a case-duplicate table must succeed");

    TableDtoPrimaryKey primaryKey =
        TableDtoPrimaryKey.builder()
            .tableId("case_duplicate_exact_write_test")
            .databaseId(TABLE_DTO.getDatabaseId())
            .build();
    openHouseInternalRepository.deleteById(primaryKey);
    Assertions.assertFalse(openHouseInternalRepository.existsById(primaryKey));
  }

  private TableDto createTableWithFormerPartitionColumn(
      TableDtoPrimaryKey primaryKey, boolean partitionColumnDropEnabled)
      throws AlreadyExistsException, HistoricPartitionColumnRemovedException,
          InvalidSchemaEvolutionException, RequestValidationFailureException,
          TableCountLimitExceededException, UnsupportedClientOperationException {
    Schema schema =
        new Schema(
            required(1, "id", Types.LongType.get()), optional(2, "data", Types.StringType.get()));
    Map<String, String> properties = new HashMap<>();
    properties.put(CatalogConstants.RTAS_ENABLED_TABLE_PROP, "true");
    properties.put(
        CatalogConstants.RTAS_PARTITION_COLUMN_DROP_ENABLED_TABLE_PROP,
        Boolean.toString(partitionColumnDropEnabled));
    TableDto creation =
        TABLE_DTO
            .toBuilder()
            .databaseId(primaryKey.getDatabaseId())
            .tableId(primaryKey.getTableId())
            .tableVersion(INITIAL_TABLE_VERSION)
            .schema(SchemaParser.toJson(schema))
            .timePartitioning(null)
            .clustering(
                Collections.singletonList(ClusteringColumn.builder().columnName("id").build()))
            .sortOrder(null)
            .policies(null)
            .tableProperties(properties)
            .build();
    TableDto existing = openHouseInternalRepository.save(creation);
    TableIdentifier identifier =
        TableIdentifier.of(primaryKey.getDatabaseId(), primaryKey.getTableId());
    TableDto unpartitioned =
        openHouseInternalRepository.save(
            existing
                .toBuilder()
                .tableVersion(existing.getTableLocation())
                .clustering(null)
                .replaceCommit(true)
                .build());
    Assertions.assertTrue(catalog.loadTable(identifier).spec().isUnpartitioned());
    return unpartitioned;
  }

  private TableDtoPrimaryKey getPrimaryKey(TableDto tableDto) {
    return TableDtoPrimaryKey.builder()
        .databaseId(tableDto.getDatabaseId())
        .tableId(tableDto.getTableId())
        .build();
  }

  private HouseTablePrimaryKey getHouseTablePrimaryKey(TableDtoPrimaryKey primaryKey) {
    return HouseTablePrimaryKey.builder()
        .databaseId(primaryKey.getDatabaseId())
        .tableId(primaryKey.getTableId())
        .build();
  }

  private void verifyTable(TableDto table) {
    Assertions.assertEquals(TABLE_DTO.getTableId(), table.getTableId());
    Assertions.assertEquals(TABLE_DTO.getDatabaseId(), table.getDatabaseId());
    Assertions.assertEquals(TABLE_DTO.getClusterId(), table.getClusterId());
    Assertions.assertEquals(TABLE_DTO.getTableUri(), table.getTableUri());
    Path path =
        Paths.get(
            "file:",
            storageManager.getDefaultStorage().getClient().getRootPrefix(),
            table.getDatabaseId(),
            table.getTableId() + "-" + table.getTableUUID());
    Assertions.assertEquals(TABLE_DTO.getTimePartitioning(), table.getTimePartitioning());
    Assertions.assertEquals(TABLE_DTO.getClustering(), table.getClustering());
    Assertions.assertTrue(table.getTableLocation().startsWith(path.toString()));
  }

  private void verifyTable(HouseTable table) {
    Assertions.assertEquals(TABLE_DTO.getTableId(), table.getTableId());
    Assertions.assertEquals(TABLE_DTO.getDatabaseId(), table.getDatabaseId());
    Assertions.assertEquals(TABLE_DTO.getClusterId(), table.getClusterId());
    Assertions.assertEquals(TABLE_DTO.getTableUri(), table.getTableUri());
    Path path =
        Paths.get(
            storageManager.getDefaultStorage().getClient().getRootPrefix(),
            table.getDatabaseId(),
            table.getTableId() + "-" + table.getTableUUID());
    Assertions.assertTrue(table.getTableLocation().startsWith(path.toString()));
  }

  /* The stand-in shares one key space, so it must discriminate exactly as the server does. */

  private static final String ISOLATION_DB = "entity_type_isolation_db";

  private static HouseTable isolationRow(String tableId, String entityType) {
    return HouseTable.builder()
        .databaseId(ISOLATION_DB)
        .tableId(tableId)
        .tableLocation("/loc/" + tableId + "/00001-a.metadata.json")
        .tableVersion("INITIAL_VERSION")
        .storageType("local")
        .entityType(entityType)
        .build();
  }

  private static HouseTablePrimaryKey isolationKey(String tableId) {
    return HouseTablePrimaryKey.builder().databaseId(ISOLATION_DB).tableId(tableId).build();
  }

  private void seedIsolationRows() {
    houseTablesRepository.save(isolationRow("view_a", "VIEW"));
    houseTablesRepository.save(isolationRow("view_b", "VIEW"));
    houseTablesRepository.save(isolationRow("table_a", "TABLE"));
    houseTablesRepository.save(isolationRow("legacy_a", null));
  }

  private void deleteIsolationRows() {
    for (String tableId : Arrays.asList("view_a", "view_b", "view_c", "table_a", "legacy_a")) {
      if (houseTablesRepository.findEntityById(isolationKey(tableId)).isPresent()) {
        houseTablesRepository.deleteById(isolationKey(tableId));
      }
    }
  }

  @Test
  void houseTableStandInKeepsTableAndViewReadsApart() {
    seedIsolationRows();
    try {
      Assertions.assertFalse(
          houseTablesRepository.findById(isolationKey("view_a")).isPresent(),
          "a view at a shared key must be absent from the table point read");
      Assertions.assertEquals(
          "TABLE", houseTablesRepository.findById(isolationKey("table_a")).get().getEntityType());
      Assertions.assertEquals(
          "TABLE",
          houseTablesRepository.findById(isolationKey("legacy_a")).get().getEntityType(),
          "a row written before the discriminator existed is a table");

      Assertions.assertTrue(houseTablesRepository.findViewById(isolationKey("view_a")).isPresent());
      Assertions.assertFalse(
          houseTablesRepository.findViewById(isolationKey("table_a")).isPresent());
      Assertions.assertFalse(
          houseTablesRepository.findViewById(isolationKey("legacy_a")).isPresent());

      Assertions.assertEquals(
          "VIEW",
          houseTablesRepository.findEntityById(isolationKey("view_a")).get().getEntityType());
      Assertions.assertEquals(
          "TABLE",
          houseTablesRepository.findEntityById(isolationKey("legacy_a")).get().getEntityType(),
          "the neutral read resolves a legacy null the way the server's converter does");
      Assertions.assertFalse(
          houseTablesRepository.findEntityById(isolationKey("absent")).isPresent());
    } finally {
      deleteIsolationRows();
    }
  }

  @Test
  void houseTableStandInFiltersEntityTypeBeforeItPaginates() {
    seedIsolationRows();
    try {
      List<HouseTable> unpaged = houseTablesRepository.findAllByDatabaseId(ISOLATION_DB);
      Assertions.assertEquals(
          Arrays.asList("legacy_a", "table_a"),
          unpaged.stream().map(HouseTable::getTableId).sorted().collect(Collectors.toList()));
      Assertions.assertTrue(
          unpaged.stream().allMatch(row -> "TABLE".equals(row.getEntityType())),
          "every row the unpaged list returns must report its resolved type, legacy included: "
              + unpaged.stream()
                  .map(row -> row.getTableId() + "=" + row.getEntityType())
                  .collect(Collectors.toList()));

      Page<HouseTable> firstTablePage =
          houseTablesRepository.findAllByDatabaseId(
              ISOLATION_DB, PageRequest.of(0, 1, Sort.by("tableId").ascending()));
      Page<HouseTable> secondTablePage =
          houseTablesRepository.findAllByDatabaseId(
              ISOLATION_DB, PageRequest.of(1, 1, Sort.by("tableId").ascending()));
      Assertions.assertEquals(
          2L, firstTablePage.getTotalElements(), "views must not inflate a table page total");
      Assertions.assertEquals(2, firstTablePage.getTotalPages());
      Assertions.assertEquals("legacy_a", firstTablePage.getContent().get(0).getTableId());
      Assertions.assertEquals("table_a", secondTablePage.getContent().get(0).getTableId());
      Assertions.assertEquals(
          "TABLE",
          firstTablePage.getContent().get(0).getEntityType(),
          "the legacy row is hydrated on the paginated overload too");
      Assertions.assertEquals("TABLE", secondTablePage.getContent().get(0).getEntityType());

      Page<HouseTable> firstViewPage =
          houseTablesRepository.findAllViewsByDatabaseId(
              ISOLATION_DB, PageRequest.of(0, 1, Sort.by("tableId").ascending()));
      Page<HouseTable> secondViewPage =
          houseTablesRepository.findAllViewsByDatabaseId(
              ISOLATION_DB, PageRequest.of(1, 1, Sort.by("tableId").ascending()));
      Assertions.assertEquals(2L, firstViewPage.getTotalElements());
      Assertions.assertEquals(2, firstViewPage.getTotalPages());
      Assertions.assertEquals("view_a", firstViewPage.getContent().get(0).getTableId());
      Assertions.assertEquals(
          "view_b",
          secondViewPage.getContent().get(0).getTableId(),
          "view pagination must be isolated from the table rows sharing the key space");
      Assertions.assertEquals("VIEW", firstViewPage.getContent().get(0).getEntityType());
    } finally {
      deleteIsolationRows();
    }
  }

  /** The sort was applied in SQL; dropping it makes page two an arbitrary set of rows. */
  @Test
  void houseTableStandInHonoursTheRequestedSortAcrossPages() {
    seedIsolationRows();
    houseTablesRepository.save(isolationRow("table_b", "TABLE"));
    try {
      Sort descending = Sort.by("tableId").descending();
      Page<HouseTable> first =
          houseTablesRepository.findAllByDatabaseId(ISOLATION_DB, PageRequest.of(0, 2, descending));
      Page<HouseTable> second =
          houseTablesRepository.findAllByDatabaseId(ISOLATION_DB, PageRequest.of(1, 2, descending));

      Assertions.assertEquals(3L, first.getTotalElements());
      Assertions.assertEquals(
          Arrays.asList("table_b", "table_a"),
          first.getContent().stream().map(HouseTable::getTableId).collect(Collectors.toList()));
      Assertions.assertEquals(
          Collections.singletonList("legacy_a"),
          second.getContent().stream().map(HouseTable::getTableId).collect(Collectors.toList()));
      Assertions.assertEquals(
          descending, first.getSort(), "the returned page must report the sort it was asked for");
    } finally {
      if (houseTablesRepository.findEntityById(isolationKey("table_b")).isPresent()) {
        houseTablesRepository.deleteById(isolationKey("table_b"));
      }
      deleteIsolationRows();
    }
  }

  /** Case-insensitive ordering lives in the SQL, so a hand-written comparator would drop it. */
  @Test
  void houseTableStandInHonoursCaseInsensitiveOrdering() {
    houseTablesRepository.save(isolationRow("B_upper", "TABLE"));
    houseTablesRepository.save(isolationRow("a_lower", "TABLE"));
    try {
      Page<HouseTable> ignoringCase =
          houseTablesRepository.findAllByDatabaseId(
              ISOLATION_DB, PageRequest.of(0, 10, Sort.by(Sort.Order.asc("tableId").ignoreCase())));

      Assertions.assertEquals(
          Arrays.asList("a_lower", "B_upper"),
          ignoringCase.getContent().stream()
              .map(HouseTable::getTableId)
              .collect(Collectors.toList()),
          "an ignore-case ascending sort must order the rows as the database would");
    } finally {
      for (String tableId : Arrays.asList("B_upper", "a_lower")) {
        if (houseTablesRepository.findEntityById(isolationKey(tableId)).isPresent()) {
          houseTablesRepository.deleteById(isolationKey(tableId));
        }
      }
    }
  }

  @Test
  void houseTableStandInStampsAndDeletesViewsWithoutTouchingTables() {
    seedIsolationRows();
    try {
      HouseTable saved = houseTablesRepository.saveView(isolationRow("view_c", null));
      Assertions.assertEquals("VIEW", saved.getEntityType(), "the view route stamps the type");
      Assertions.assertFalse(
          houseTablesRepository.findById(isolationKey("view_c")).isPresent(),
          "a stamped view stays out of the table path");

      Assertions.assertTrue(houseTablesRepository.deleteViewById(isolationKey("view_c")));
      Assertions.assertFalse(
          houseTablesRepository.findEntityById(isolationKey("view_c")).isPresent());

      Assertions.assertFalse(
          houseTablesRepository.deleteViewById(isolationKey("table_a")),
          "a typed delete must decline a table rather than remove it");
      Assertions.assertFalse(
          houseTablesRepository.deleteViewById(isolationKey("legacy_a")),
          "a typed delete must decline a legacy row rather than remove it");
      Assertions.assertTrue(
          houseTablesRepository.findEntityById(isolationKey("table_a")).isPresent());
      Assertions.assertTrue(
          houseTablesRepository.findEntityById(isolationKey("legacy_a")).isPresent());
    } finally {
      deleteIsolationRows();
    }
  }

  private static final String OCCUPATION_DB = TABLE_DTO.getDatabaseId();

  private HouseTablePrimaryKey occupationKey(String tableId) {
    return HouseTablePrimaryKey.builder().databaseId(OCCUPATION_DB).tableId(tableId).build();
  }

  private TableDto createDtoFor(String tableId) {
    return TABLE_DTO.toBuilder().tableId(tableId).tableVersion(INITIAL_TABLE_VERSION).build();
  }

  private void seedViewRow(String tableId) {
    houseTablesRepository.saveView(
        HouseTable.builder()
            .databaseId(OCCUPATION_DB)
            .tableId(tableId)
            .tableLocation("/loc/" + tableId + "/00001-a.metadata.json")
            .tableVersion("INITIAL_VERSION")
            .storageType("local")
            .build());
  }

  /**
   * The create/update decision is made by exactly one neutral occupancy read at the table's key,
   * never the TABLE-typed existence probe or the raw House Table lookup. Assert-only: it verifies
   * already-recorded interactions and neither reads, captures, resets, nor invokes production.
   */
  private void verifySingleNeutralLookup(String tableId) {
    Mockito.verify((OpenHouseInternalCatalog) catalog, Mockito.times(1))
        .findEntityById(TableIdentifier.of(OCCUPATION_DB, tableId));
    Mockito.verify(catalog, Mockito.never()).tableExists(Mockito.any());
    Mockito.verify((OpenHouseInternalCatalog) catalog, Mockito.never())
        .findHouseTable(Mockito.any());
  }

  @Test
  void tableCreateOverAViewFailsCleanlyWithoutAllocatingOrWriting() {
    String tableId = "occupied_by_a_view";
    seedViewRow(tableId);
    Mockito.clearInvocations(storageSelector, tablePolicyManager, catalog);
    try {
      HouseTable before = houseTablesRepository.findEntityById(occupationKey(tableId)).get();

      AlreadyExistsException thrown =
          Assertions.assertThrows(
              AlreadyExistsException.class,
              () -> openHouseInternalRepository.save(createDtoFor(tableId)));
      Assertions.assertTrue(thrown.getMessage().contains("VIEW"), thrown.getMessage());
      Assertions.assertTrue(
          thrown.getMessage().contains(OCCUPATION_DB + "." + tableId), thrown.getMessage());

      // The whole point: it fails before the create branch does any work.
      Mockito.verify(tablePolicyManager, Mockito.never())
          .managePoliciesOnCreateIfNeeded(Mockito.any());
      Mockito.verify(storageSelector, Mockito.never()).selectStorage(OCCUPATION_DB, tableId);
      // An unchanged row would also survive a no-op rewrite, so pin that no branch that could
      // write ever ran: a create or replace builds a table, an update loads one.
      Mockito.verify(catalog, Mockito.never()).buildTable(Mockito.any(), Mockito.any());
      Mockito.verify(catalog, Mockito.never()).loadTable(Mockito.any());
      // Decision boundary: exactly one neutral read; no tableExists probe, no TABLE-typed lookup.
      verifySingleNeutralLookup(tableId);

      HouseTable after = houseTablesRepository.findEntityById(occupationKey(tableId)).get();
      Assertions.assertEquals("VIEW", after.getEntityType());
      Assertions.assertEquals(before.getTableLocation(), after.getTableLocation());
    } finally {
      // Type-agnostic: without the fix the create overwrites the view, leaving a table row behind.
      if (houseTablesRepository.findEntityById(occupationKey(tableId)).isPresent()) {
        houseTablesRepository.deleteById(occupationKey(tableId));
      }
    }
  }

  @Test
  void tableCreateOverALegacyRowIsStillTreatedAsAnExistingTable()
      throws AlreadyExistsException, HistoricPartitionColumnRemovedException,
          InvalidSchemaEvolutionException, RequestValidationFailureException,
          TableCountLimitExceededException, UnsupportedClientOperationException {
    String tableId = "occupied_by_a_legacy_row";
    TableDto created = openHouseInternalRepository.save(createDtoFor(tableId));
    try {
      HouseTable stored = houseTablesRepository.findEntityById(occupationKey(tableId)).get();
      houseTablesRepository.save(stored.toBuilder().entityType(null).build());
      Assertions.assertNull(
          h2Repository.findByDatabaseIdAndTableId(OCCUPATION_DB, tableId).get().getEntityType(),
          "the row must really be stored with no discriminator, not merely read back as one");

      TableDto update = created.toBuilder().tableVersion(created.getTableLocation()).build();
      Assertions.assertDoesNotThrow(() -> openHouseInternalRepository.save(update));
    } finally {
      openHouseInternalRepository.deleteById(
          TableDtoPrimaryKey.builder().databaseId(OCCUPATION_DB).tableId(tableId).build());
    }
  }

  @Test
  void tableCreateOverAnExistingTableStillRoutesToTheUpdatePath()
      throws AlreadyExistsException, HistoricPartitionColumnRemovedException,
          InvalidSchemaEvolutionException, RequestValidationFailureException,
          TableCountLimitExceededException, UnsupportedClientOperationException {
    String tableId = "occupied_by_a_table";
    TableDto created = openHouseInternalRepository.save(createDtoFor(tableId));
    try {
      TableDto update = created.toBuilder().tableVersion(created.getTableLocation()).build();
      Mockito.clearInvocations(catalog);
      Assertions.assertDoesNotThrow(() -> openHouseInternalRepository.save(update));
      // Decision boundary: one neutral read routes to the update path; no tableExists/typed probe.
      verifySingleNeutralLookup(tableId);
      Assertions.assertEquals(
          "TABLE",
          houseTablesRepository.findEntityById(occupationKey(tableId)).get().getEntityType());
    } finally {
      openHouseInternalRepository.deleteById(
          TableDtoPrimaryKey.builder().databaseId(OCCUPATION_DB).tableId(tableId).build());
    }
  }

  @Test
  void tableCreateOnAFreeNameStillAllocatesAndCreates()
      throws AlreadyExistsException, HistoricPartitionColumnRemovedException,
          InvalidSchemaEvolutionException, RequestValidationFailureException,
          TableCountLimitExceededException, UnsupportedClientOperationException {
    String tableId = "free_name_for_a_table";
    Mockito.clearInvocations(storageSelector, catalog);
    try {
      TableDto created = openHouseInternalRepository.save(createDtoFor(tableId));

      Assertions.assertNotNull(created.getTableLocation());
      Mockito.verify(storageSelector, Mockito.atLeastOnce()).selectStorage(OCCUPATION_DB, tableId);
      // Decision boundary: one neutral read routes to create; no tableExists/typed probe.
      verifySingleNeutralLookup(tableId);
      Assertions.assertEquals(
          "TABLE",
          houseTablesRepository.findEntityById(occupationKey(tableId)).get().getEntityType());
    } finally {
      openHouseInternalRepository.deleteById(
          TableDtoPrimaryKey.builder().databaseId(OCCUPATION_DB).tableId(tableId).build());
    }
  }

  @Test
  void viewOccupantIsInvisibleToTheTableTypedExistenceChecks() {
    // Central redesign proof: with the override gone, tableExists/existsById use the TABLE-typed
    // read, so a view at the name reads as absent (no conflict thrown) and via no neutral read.
    String tableId = "view_for_existence_probe";
    seedViewRow(tableId);
    TableIdentifier viewId = TableIdentifier.of(OCCUPATION_DB, tableId);
    TableDtoPrimaryKey viewKey =
        TableDtoPrimaryKey.builder().databaseId(OCCUPATION_DB).tableId(tableId).build();
    Mockito.clearInvocations(catalog);
    try {
      Assertions.assertFalse(catalog.tableExists(viewId));
      Assertions.assertFalse(openHouseInternalRepository.existsById(viewKey));
      Mockito.verify((OpenHouseInternalCatalog) catalog, Mockito.never())
          .findEntityById(Mockito.any(TableIdentifier.class));
      Assertions.assertEquals(
          "VIEW",
          houseTablesRepository.findEntityById(occupationKey(tableId)).get().getEntityType());
    } finally {
      houseTablesRepository.deleteById(occupationKey(tableId));
    }
  }
}
