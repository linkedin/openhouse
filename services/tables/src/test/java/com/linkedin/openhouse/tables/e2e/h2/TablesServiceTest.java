package com.linkedin.openhouse.tables.e2e.h2;

import static com.linkedin.openhouse.common.api.validator.ValidatorConstants.INITIAL_TABLE_VERSION;
import static com.linkedin.openhouse.common.schema.IcebergSchemaHelper.*;
import static com.linkedin.openhouse.tables.e2e.h2.ValidationUtilities.*;
import static com.linkedin.openhouse.tables.model.TableModelConstants.*;

import com.google.common.collect.ImmutableMap;
import com.linkedin.openhouse.cluster.storage.StorageManager;
import com.linkedin.openhouse.common.exception.AlreadyExistsException;
import com.linkedin.openhouse.common.exception.ClientCapabilityMissingException;
import com.linkedin.openhouse.common.exception.EntityConcurrentModificationException;
import com.linkedin.openhouse.common.exception.HistoricPartitionColumnRemovedException;
import com.linkedin.openhouse.common.exception.InvalidSchemaEvolutionException;
import com.linkedin.openhouse.common.exception.LockConflictException;
import com.linkedin.openhouse.common.exception.NoSuchSoftDeletedUserTableException;
import com.linkedin.openhouse.common.exception.NoSuchUserTableException;
import com.linkedin.openhouse.common.exception.OpenHouseCommitStateUnknownException;
import com.linkedin.openhouse.common.exception.RequestValidationFailureException;
import com.linkedin.openhouse.common.exception.SystemOnlyLockAccessDeniedException;
import com.linkedin.openhouse.common.exception.TableCountLimitExceededException;
import com.linkedin.openhouse.common.exception.UnsupportedClientOperationException;
import com.linkedin.openhouse.common.test.cluster.PropertyOverrideContextInitializer;
import com.linkedin.openhouse.common.test.schema.ResourceIoHelper;
import com.linkedin.openhouse.internal.catalog.CatalogConstants;
import com.linkedin.openhouse.internal.catalog.model.HouseTable;
import com.linkedin.openhouse.internal.catalog.model.SoftDeletedTableDto;
import com.linkedin.openhouse.internal.catalog.model.SoftDeletedTablePrimaryKey;
import com.linkedin.openhouse.tables.api.spec.v0.request.CreateUpdateLockRequestBody;
import com.linkedin.openhouse.tables.api.spec.v0.request.UpdateAclPoliciesRequestBody;
import com.linkedin.openhouse.tables.api.spec.v0.request.components.LockReason;
import com.linkedin.openhouse.tables.api.spec.v0.request.components.TimePartitionSpec;
import com.linkedin.openhouse.tables.authorization.AuthorizationHandler;
import com.linkedin.openhouse.tables.authorization.Privileges;
import com.linkedin.openhouse.tables.common.TableType;
import com.linkedin.openhouse.tables.model.DatabaseDto;
import com.linkedin.openhouse.tables.model.TableDto;
import com.linkedin.openhouse.tables.repository.OpenHouseInternalRepository;
import com.linkedin.openhouse.tables.services.TablesService;
import com.linkedin.openhouse.tables.utils.AuthorizationUtils;
import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Arrays;
import java.util.Collections;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.iceberg.Schema;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.boot.test.mock.mockito.SpyBean;
import org.springframework.data.domain.Page;
import org.springframework.data.util.Pair;
import org.springframework.security.access.AccessDeniedException;
import org.springframework.test.context.ContextConfiguration;
import org.springframework.test.util.AopTestUtils;

@SpringBootTest(classes = SpringH2Application.class)
@ContextConfiguration(initializers = PropertyOverrideContextInitializer.class)
public class TablesServiceTest {

  @Autowired TablesService tablesService;

  @SpyBean OpenHouseInternalRepository openHouseInternalRepository;

  @Autowired StorageManager storageManager;

  @MockBean AuthorizationHandler authorizationHandler;

  @Autowired AuthorizationUtils authorizationUtils;

  @BeforeEach
  public void setup() {
    Mockito.when(
            authorizationHandler.checkAccessDecision(
                Mockito.any(), (DatabaseDto) Mockito.any(), Mockito.any()))
        .thenReturn(true);
    Mockito.when(
            authorizationHandler.checkAccessDecision(
                Mockito.any(), (TableDto) Mockito.any(), Mockito.any()))
        .thenReturn(true);
  }

  private void compareTables(TableDto expected, TableDto actual, TableDto previousVersion) {
    Assertions.assertEquals(expected.getClusterId(), actual.getClusterId());
    Assertions.assertEquals(expected.getDatabaseId(), actual.getDatabaseId());
    Assertions.assertEquals(expected.getTableId(), actual.getTableId());
    Assertions.assertEquals(expected.getTableUri(), actual.getTableUri());
    Path expectedPath =
        Paths.get(
            "file:",
            storageManager.getDefaultStorage().getClient().getRootPrefix(),
            actual.getDatabaseId(),
            actual.getTableId() + "-" + actual.getTableUUID());
    Assertions.assertTrue(actual.getTableLocation().startsWith(expectedPath.toString()));
    if (previousVersion != null) {
      Assertions.assertEquals(
          stripPathScheme(previousVersion.getTableLocation()), actual.getTableVersion());
    } else {
      Assertions.assertEquals(INITIAL_TABLE_VERSION, actual.getTableVersion());
    }
  }

  private TableDto verifyPutTableRequest(
      TableDto tableDto, TableDto previousTableDto, boolean isCreate)
      throws AlreadyExistsException, ClientCapabilityMissingException,
          EntityConcurrentModificationException, HistoricPartitionColumnRemovedException,
          InvalidSchemaEvolutionException, OpenHouseCommitStateUnknownException,
          RequestValidationFailureException, TableCountLimitExceededException,
          UnsupportedClientOperationException {
    Pair<TableDto, Boolean> putResult;
    putResult =
        tablesService.putTable(buildCreateUpdateTableRequestBody(tableDto), TEST_USER, isCreate);
    compareTables(tableDto, putResult.getFirst(), previousTableDto);
    Assertions.assertEquals(
        isCreate,
        putResult.getSecond(),
        "Table exists flag should" + (isCreate ? " not " : " ") + "be set");
    return putResult.getFirst();
  }

  private void verifyPutIdenticalTableRequest(TableDto tableDto, TableDto previousTableDto)
      throws AlreadyExistsException, ClientCapabilityMissingException,
          EntityConcurrentModificationException, HistoricPartitionColumnRemovedException,
          InvalidSchemaEvolutionException, OpenHouseCommitStateUnknownException,
          RequestValidationFailureException, TableCountLimitExceededException,
          UnsupportedClientOperationException {
    Pair<TableDto, Boolean> putResult;
    putResult = tablesService.putTable(buildCreateUpdateTableRequestBody(tableDto), null, false);
    Assertions.assertEquals(tableDto, previousTableDto);
    // If putting identical TableDto object, the updates in HTS doesn't happen and overwrite flag
    // should be false
    Assertions.assertFalse(putResult.getSecond());
  }

  private void verifyGetTableRequest(TableDto tableDto)
      throws ClientCapabilityMissingException, NoSuchUserTableException,
          RequestValidationFailureException, SystemOnlyLockAccessDeniedException {
    compareTables(
        tableDto,
        tablesService.getTable(tableDto.getDatabaseId(), tableDto.getTableId(), TEST_USER),
        null);
  }

  @Test
  public void testTableService()
      throws AlreadyExistsException, ClientCapabilityMissingException,
          EntityConcurrentModificationException, HistoricPartitionColumnRemovedException,
          InvalidSchemaEvolutionException, NoSuchUserTableException,
          OpenHouseCommitStateUnknownException, RequestValidationFailureException,
          TableCountLimitExceededException, UnsupportedClientOperationException {
    // Create Table
    TableDto putResultCreate = verifyPutTableRequest(TABLE_DTO, null, true);
    TableDto putResultCreateSameDB = verifyPutTableRequest(TABLE_DTO_SAME_DB, null, true);
    TableDto putResultCreateDiffDB = verifyPutTableRequest(TABLE_DTO_DIFF_DB, null, true);

    // Read Table
    verifyGetTableRequest(TABLE_DTO);
    verifyGetTableRequest(TABLE_DTO_SAME_DB);
    verifyGetTableRequest(TABLE_DTO_DIFF_DB);

    // Attempt to update table with the exactly same object - Should have no impact on the Table
    // version
    verifyPutIdenticalTableRequest(putResultCreate, putResultCreate);
    verifyPutIdenticalTableRequest(putResultCreateSameDB, putResultCreateSameDB);
    verifyPutIdenticalTableRequest(putResultCreateSameDB, putResultCreateSameDB);

    // Update Table with valid schema change (adding a new required field)
    TableDto updatedPutResultCreate =
        verifyPutTableRequest(evolveDummySchema(putResultCreate), putResultCreate, false);
    Assertions.assertEquals(
        updatedPutResultCreate.getTableVersion(),
        stripPathScheme(putResultCreate.getTableLocation()));
    TableDto updatedPutResultCreateSameDB =
        verifyPutTableRequest(
            evolveDummySchema(putResultCreateSameDB), putResultCreateSameDB, false);
    Assertions.assertEquals(
        updatedPutResultCreateSameDB.getTableVersion(),
        stripPathScheme(putResultCreateSameDB.getTableLocation()));
    TableDto updatedPutResultCreateDiffDB =
        verifyPutTableRequest(
            evolveDummySchema(putResultCreateDiffDB), putResultCreateDiffDB, false);
    Assertions.assertEquals(
        updatedPutResultCreateDiffDB.getTableVersion(),
        stripPathScheme(putResultCreateDiffDB.getTableLocation()));

    // Delete Table
    tablesService.deleteTable(TABLE_DTO.getDatabaseId(), TABLE_DTO.getTableId(), TEST_USER);
    tablesService.deleteTable(
        TABLE_DTO_SAME_DB.getDatabaseId(), TABLE_DTO_SAME_DB.getTableId(), TEST_USER);
    tablesService.deleteTable(
        TABLE_DTO_DIFF_DB.getDatabaseId(), TABLE_DTO_DIFF_DB.getTableId(), TEST_USER);

    // Read After Delete
    Assertions.assertThrows(
        NoSuchUserTableException.class,
        () -> tablesService.getTable(TABLE_DTO.getDatabaseId(), TABLE_DTO.getTableId(), TEST_USER));
  }

  @Test
  public void testInvalidSchemaEvolution()
      throws AlreadyExistsException, ClientCapabilityMissingException,
          EntityConcurrentModificationException, HistoricPartitionColumnRemovedException,
          IOException, InvalidSchemaEvolutionException, NoSuchUserTableException,
          OpenHouseCommitStateUnknownException, RequestValidationFailureException,
          TableCountLimitExceededException, UnsupportedClientOperationException {
    // Setup: Create the base tableDTO.
    TableDto putResultCreate = verifyPutTableRequest(TABLE_DTO, null, true);

    // case I: Invalid schema evolution by illegal type promotion
    String invalidTypePromo =
        ResourceIoHelper.getSchemaJsonFromResource("invalid_type_promote.json");
    Assertions.assertThrows(
        InvalidSchemaEvolutionException.class,
        () ->
            verifyPutTableRequest(
                decorateSchemaEvolution(putResultCreate, invalidTypePromo),
                putResultCreate,
                false));

    // Clean up
    tablesService.deleteTable(TABLE_DTO.getDatabaseId(), TABLE_DTO.getTableId(), TEST_USER);

    Assertions.assertThrows(
        NoSuchUserTableException.class,
        () -> tablesService.getTable(TABLE_DTO.getDatabaseId(), TABLE_DTO.getTableId(), TEST_USER));
  }

  @Test
  public void testSimpleFieldUpdate()
      throws AlreadyExistsException, ClientCapabilityMissingException,
          EntityConcurrentModificationException, HistoricPartitionColumnRemovedException,
          IOException, InvalidSchemaEvolutionException, NoSuchUserTableException,
          OpenHouseCommitStateUnknownException, RequestValidationFailureException,
          TableCountLimitExceededException, UnsupportedClientOperationException {
    String baseSchema = ResourceIoHelper.getSchemaJsonFromResource("field_update/base.json");
    TableDto baseResult =
        verifyPutTableRequest(decorateSchemaEvolution(TABLE_DTO, baseSchema), null, true);
    String baseInt2Long =
        ResourceIoHelper.getSchemaJsonFromResource("field_update/base_int2long.json");
    TableDto updatedResult =
        verifyPutTableRequest(decorateSchemaEvolution(baseResult, baseInt2Long), baseResult, false);

    // Verify version
    Assertions.assertEquals(
        stripPathScheme(baseResult.getTableLocation()), updatedResult.getTableVersion());

    // Verify schema updated
    // Again schema's namespace might be not matching so only compare fields.
    Assertions.assertTrue(
        getSchemaFromSchemaJson(updatedResult.getSchema())
            .sameSchema(getSchemaFromSchemaJson(baseInt2Long)));

    // Clean up
    tablesService.deleteTable(TABLE_DTO.getDatabaseId(), TABLE_DTO.getTableId(), TEST_USER);

    Assertions.assertThrows(
        NoSuchUserTableException.class,
        () -> tablesService.getTable(TABLE_DTO.getDatabaseId(), TABLE_DTO.getTableId(), TEST_USER));
  }

  @Test
  public void testTableGetFailIfDoesntExist() {
    Assertions.assertThrows(
        NoSuchUserTableException.class,
        () -> tablesService.getTable("DB_NOT_FOUND", "TBL_NOT_FOUND", TEST_USER));
  }

  @Test
  public void testTableCreateFailsIfAlreadyExist()
      throws AlreadyExistsException, ClientCapabilityMissingException,
          EntityConcurrentModificationException, HistoricPartitionColumnRemovedException,
          InvalidSchemaEvolutionException, NoSuchUserTableException,
          OpenHouseCommitStateUnknownException, RequestValidationFailureException,
          TableCountLimitExceededException, UnsupportedClientOperationException {
    verifyPutTableRequest(TABLE_DTO, null, true);
    Assertions.assertThrows(
        AlreadyExistsException.class,
        () ->
            tablesService.putTable(buildCreateUpdateTableRequestBody(TABLE_DTO), TEST_USER, true));
    tablesService.deleteTable(TABLE_DTO.getDatabaseId(), TABLE_DTO.getTableId(), TEST_USER);
  }

  @Test
  public void testTablePutDoesNotFailIfAlreadyExist()
      throws AlreadyExistsException, ClientCapabilityMissingException,
          EntityConcurrentModificationException, HistoricPartitionColumnRemovedException,
          InvalidSchemaEvolutionException, NoSuchUserTableException,
          OpenHouseCommitStateUnknownException, RequestValidationFailureException,
          TableCountLimitExceededException, UnsupportedClientOperationException {
    verifyPutTableRequest(TABLE_DTO, null, true);
    Assertions.assertDoesNotThrow(
        () -> tablesService.putTable(CREATE_TABLE_REQUEST_BODY, TEST_USER, false));
    tablesService.deleteTable(TABLE_DTO.getDatabaseId(), TABLE_DTO.getTableId(), TEST_USER);
  }

  @Test
  public void testStagedReplaceChecksUpdateTableMetadataPrivilege()
      throws AlreadyExistsException, ClientCapabilityMissingException,
          EntityConcurrentModificationException, HistoricPartitionColumnRemovedException,
          InvalidSchemaEvolutionException, NoSuchUserTableException,
          OpenHouseCommitStateUnknownException, RequestValidationFailureException,
          TableCountLimitExceededException, UnsupportedClientOperationException {
    TableDto tableDto =
        TABLE_DTO
            .toBuilder()
            .databaseId("rtas_auth_database")
            .tableId("rtas_auth_table")
            .tableUri(CLUSTER_NAME + ".rtas_auth_database.rtas_auth_table")
            .policies(null)
            .tableProperties(
                ImmutableMap.<String, String>builder()
                    .putAll(TABLE_DTO.getTableProperties())
                    .put(CatalogConstants.RTAS_ENABLED_TABLE_PROP, "true")
                    .build())
            .build();
    TableDto createdTable = verifyPutTableRequest(tableDto, null, true);
    Mockito.clearInvocations(authorizationHandler);

    Assertions.assertDoesNotThrow(
        () ->
            tablesService.putTable(
                buildCreateUpdateTableRequestBody(tableDto)
                    .toBuilder()
                    .baseTableVersion(createdTable.getTableLocation())
                    .stageReplace(true)
                    .build(),
                TEST_USER,
                false));

    Mockito.verify(authorizationHandler)
        .checkAccessDecision(TEST_USER, createdTable, Privileges.UPDATE_TABLE_METADATA);
    tablesService.deleteTable(tableDto.getDatabaseId(), tableDto.getTableId(), TEST_USER);
  }

  @Test
  public void testTableDeleteThatDoesNotExist() {
    Assertions.assertThrows(
        NoSuchUserTableException.class,
        () -> tablesService.getTable(TABLE_DTO.getDatabaseId(), TABLE_DTO.getTableId(), TEST_USER));
  }

  @Test
  public void testTableDeleteAlreadyDeleted()
      throws AlreadyExistsException, ClientCapabilityMissingException,
          EntityConcurrentModificationException, HistoricPartitionColumnRemovedException,
          InvalidSchemaEvolutionException, NoSuchUserTableException,
          OpenHouseCommitStateUnknownException, RequestValidationFailureException,
          TableCountLimitExceededException, UnsupportedClientOperationException {
    verifyPutTableRequest(TABLE_DTO, null, true);
    tablesService.deleteTable(TABLE_DTO.getDatabaseId(), TABLE_DTO.getTableId(), TEST_USER);
    Assertions.assertThrows(
        NoSuchUserTableException.class,
        () ->
            tablesService.deleteTable(
                TABLE_DTO.getDatabaseId(), TABLE_DTO.getTableId(), TEST_USER));
  }

  /**
   * Regression test for the corrupted-metadata drop path: even when metadata.json cannot be parsed
   * (loadTable would throw), deleteTable must still succeed because it goes through the HTS-only
   * findTableRefById lookup and avoids loadTable entirely.
   */
  @Test
  public void testTableDeleteSucceedsWhenMetadataJsonIsCorrupted()
      throws AlreadyExistsException, ClientCapabilityMissingException,
          EntityConcurrentModificationException, HistoricPartitionColumnRemovedException,
          IOException, InvalidSchemaEvolutionException, OpenHouseCommitStateUnknownException,
          RequestValidationFailureException, TableCountLimitExceededException,
          UnsupportedClientOperationException {
    TableDto created = verifyPutTableRequest(TABLE_DTO, null, true);

    // tableLocation on TableDto is the metadata.json path (file:/<base>/<filename>.metadata.json).
    Path metadataPath = Paths.get(URI.create(created.getTableLocation()));
    Assertions.assertTrue(
        Files.exists(metadataPath),
        "metadata.json should exist on disk after create: " + metadataPath);

    // Corrupt the file so TableMetadataParser.read fails.
    Files.write(metadataPath, "{\"not\":\"valid iceberg metadata\"}".getBytes());

    // Sanity check: reading the table now fails because loadTable parses metadata.json.
    Assertions.assertThrows(
        Exception.class,
        () -> tablesService.getTable(TABLE_DTO.getDatabaseId(), TABLE_DTO.getTableId(), TEST_USER));

    // Drop should still succeed despite the corruption.
    Assertions.assertDoesNotThrow(
        () ->
            tablesService.deleteTable(
                TABLE_DTO.getDatabaseId(), TABLE_DTO.getTableId(), TEST_USER));

    // Verify HTS row is gone — a second delete should now hit the not-found path.
    Assertions.assertThrows(
        NoSuchUserTableException.class,
        () ->
            tablesService.deleteTable(
                TABLE_DTO.getDatabaseId(), TABLE_DTO.getTableId(), TEST_USER));
  }

  @Test
  public void testTableExists()
      throws AlreadyExistsException, ClientCapabilityMissingException,
          EntityConcurrentModificationException, HistoricPartitionColumnRemovedException,
          InvalidSchemaEvolutionException, NoSuchUserTableException,
          OpenHouseCommitStateUnknownException, RequestValidationFailureException,
          TableCountLimitExceededException, UnsupportedClientOperationException {
    Assertions.assertFalse(
        tablesService.tableExists(TABLE_DTO.getDatabaseId(), TABLE_DTO.getTableId()),
        "tableExists should be false before the table is created");

    verifyPutTableRequest(TABLE_DTO, null, true);
    Assertions.assertTrue(
        tablesService.tableExists(TABLE_DTO.getDatabaseId(), TABLE_DTO.getTableId()),
        "tableExists should be true after the table is created");

    tablesService.deleteTable(TABLE_DTO.getDatabaseId(), TABLE_DTO.getTableId(), TEST_USER);
    Assertions.assertFalse(
        tablesService.tableExists(TABLE_DTO.getDatabaseId(), TABLE_DTO.getTableId()),
        "tableExists should be false after the table is deleted");
  }

  /**
   * tableExists relies on the HTS-only findTableRefById lookup, so it must report existence without
   * parsing metadata.json — even when metadata.json is corrupted and loadTable would throw.
   */
  @Test
  public void testTableExistsWhenMetadataJsonIsCorrupted()
      throws AlreadyExistsException, ClientCapabilityMissingException,
          EntityConcurrentModificationException, HistoricPartitionColumnRemovedException,
          IOException, InvalidSchemaEvolutionException, NoSuchUserTableException,
          OpenHouseCommitStateUnknownException, RequestValidationFailureException,
          TableCountLimitExceededException, UnsupportedClientOperationException {
    TableDto created = verifyPutTableRequest(TABLE_DTO, null, true);

    try {
      Path metadataPath = Paths.get(URI.create(created.getTableLocation()));
      Files.write(metadataPath, "{\"not\":\"valid iceberg metadata\"}".getBytes());

      // getTable parses metadata.json and fails, but tableExists only consults HTS and succeeds.
      Assertions.assertThrows(
          Exception.class,
          () ->
              tablesService.getTable(TABLE_DTO.getDatabaseId(), TABLE_DTO.getTableId(), TEST_USER));
      Assertions.assertTrue(
          tablesService.tableExists(TABLE_DTO.getDatabaseId(), TABLE_DTO.getTableId()));
    } finally {
      tablesService.deleteTable(TABLE_DTO.getDatabaseId(), TABLE_DTO.getTableId(), TEST_USER);
    }
  }

  @Test
  public void testTimePartitioning()
      throws AlreadyExistsException, ClientCapabilityMissingException,
          EntityConcurrentModificationException, HistoricPartitionColumnRemovedException,
          InvalidSchemaEvolutionException, NoSuchUserTableException,
          OpenHouseCommitStateUnknownException, RequestValidationFailureException,
          TableCountLimitExceededException, UnsupportedClientOperationException {
    Schema schema =
        new Schema(
            Types.NestedField.required(1, "stringId", Types.StringType.get()),
            Types.NestedField.required(2, "timestampCol", Types.TimestampType.withoutZone()),
            Types.NestedField.required(
                3,
                "complexType2",
                Types.StructType.of(
                    Types.NestedField.optional(
                        4, "nestedTimestampCol", Types.TimestampType.withoutZone()))));
    String schemaJson = getSchemaJsonFromSchema(schema);
    TableDto putRequest = decorateSchemaEvolution(TABLE_DTO, schemaJson);

    // Test top level column
    verifyPutTableRequest(
        decorateTimePartitionSpec(
            putRequest,
            TimePartitionSpec.builder()
                .columnName("timestampCol")
                .granularity(TimePartitionSpec.Granularity.DAY)
                .build()),
        null,
        true);
    tablesService.deleteTable(TABLE_DTO.getDatabaseId(), TABLE_DTO.getTableId(), TEST_USER);

    // Test nested column
    verifyPutTableRequest(
        decorateTimePartitionSpec(
            putRequest,
            TimePartitionSpec.builder()
                .columnName("complexType2.nestedTimestampCol")
                .granularity(TimePartitionSpec.Granularity.HOUR)
                .build()),
        null,
        true);
    tablesService.deleteTable(TABLE_DTO.getDatabaseId(), TABLE_DTO.getTableId(), TEST_USER);
  }

  @Test
  public void testTimePartitioningEvolution()
      throws AlreadyExistsException, ClientCapabilityMissingException,
          EntityConcurrentModificationException, HistoricPartitionColumnRemovedException,
          InvalidSchemaEvolutionException, NoSuchUserTableException,
          OpenHouseCommitStateUnknownException, RequestValidationFailureException,
          TableCountLimitExceededException, UnsupportedClientOperationException {
    Schema schema =
        new org.apache.iceberg.Schema(
            Types.NestedField.required(1, "stringId", Types.StringType.get()),
            Types.NestedField.required(2, "timestampCol", Types.TimestampType.withoutZone()));
    TableDto putRequest = decorateSchemaEvolution(TABLE_DTO, getSchemaJsonFromSchema(schema));

    // create table succeeds
    TableDto putTableDto =
        verifyPutTableRequest(
            decorateTimePartitionSpec(
                putRequest,
                TimePartitionSpec.builder()
                    .columnName("timestampCol")
                    .granularity(TimePartitionSpec.Granularity.DAY)
                    .build()),
            null,
            true);

    // schema evolution throws error with renaming partition column
    org.apache.iceberg.Schema evolvedSchema =
        new org.apache.iceberg.Schema(
            Types.NestedField.required(1, "stringId", Types.StringType.get()),
            Types.NestedField.required(2, "timestampCol2", Types.TimestampType.withoutZone()));
    Assertions.assertThrows(
        UnsupportedClientOperationException.class,
        () ->
            tablesService.putTable(
                buildCreateUpdateTableRequestBody(
                    decorateTimePartitionSpec(
                        decorateSchemaEvolution(
                            putTableDto, getSchemaJsonFromSchema(evolvedSchema)),
                        TimePartitionSpec.builder()
                            .columnName("timestampCol2")
                            .granularity(TimePartitionSpec.Granularity.DAY)
                            .build())),
                null,
                false));

    // schema evolves successfully without renaming partition column
    org.apache.iceberg.Schema evolvedSchema2 =
        new org.apache.iceberg.Schema(
            Types.NestedField.required(1, "stringId", Types.StringType.get()),
            Types.NestedField.required(2, "timestampCol", Types.TimestampType.withoutZone()),
            Types.NestedField.optional(
                3, "newCol", Types.StringType.get())); /* newly added column has to be optional */
    Assertions.assertDoesNotThrow(
        () ->
            tablesService.putTable(
                buildCreateUpdateTableRequestBody(
                    decorateTimePartitionSpec(
                        decorateSchemaEvolution(
                            putTableDto, getSchemaJsonFromSchema(evolvedSchema2)),
                        TimePartitionSpec.builder()
                            .columnName("timestampCol")
                            .granularity(TimePartitionSpec.Granularity.DAY)
                            .build())),
                null,
                false));

    tablesService.deleteTable(TABLE_DTO.getDatabaseId(), TABLE_DTO.getTableId(), TEST_USER);
  }

  @Test
  public void testUpdateAclPoliciesOnTable()
      throws AlreadyExistsException, ClientCapabilityMissingException,
          EntityConcurrentModificationException, HistoricPartitionColumnRemovedException,
          InvalidSchemaEvolutionException, NoSuchUserTableException,
          OpenHouseCommitStateUnknownException, RequestValidationFailureException,
          TableCountLimitExceededException, UnsupportedClientOperationException {
    verifyPutTableRequest(SHARED_TABLE_DTO, null, true);
    Assertions.assertDoesNotThrow(
        () ->
            tablesService.updateAclPolicies(
                SHARED_TABLE_DTO.getDatabaseId(),
                SHARED_TABLE_DTO.getTableId(),
                UpdateAclPoliciesRequestBody.builder()
                    .role("AclEditor")
                    .principal("DUMMY_USER")
                    .operation(UpdateAclPoliciesRequestBody.Operation.GRANT)
                    .build(),
                TEST_USER));

    Assertions.assertDoesNotThrow(
        () ->
            tablesService.updateAclPolicies(
                SHARED_TABLE_DTO.getDatabaseId(),
                SHARED_TABLE_DTO.getTableId(),
                UpdateAclPoliciesRequestBody.builder()
                    .role("AclEditor")
                    .principal("DUMMY_USER")
                    .operation(UpdateAclPoliciesRequestBody.Operation.REVOKE)
                    .build(),
                TEST_USER));

    tablesService.deleteTable(
        SHARED_TABLE_DTO.getDatabaseId(), SHARED_TABLE_DTO.getTableId(), TEST_USER);
  }

  @Test
  public void testUpdateAclPoliciesOnTableThatDoesNotExist() {
    Assertions.assertThrows(
        NoSuchUserTableException.class,
        () ->
            tablesService.updateAclPolicies(
                SHARED_TABLE_DTO.getDatabaseId(),
                SHARED_TABLE_DTO.getTableId(),
                UpdateAclPoliciesRequestBody.builder()
                    .role("AclEditor")
                    .principal("DUMMY_USER")
                    .operation(UpdateAclPoliciesRequestBody.Operation.GRANT)
                    .build(),
                TEST_USER));
  }

  @Test
  public void testGetAclPoliciesOnTable()
      throws AlreadyExistsException, ClientCapabilityMissingException,
          EntityConcurrentModificationException, HistoricPartitionColumnRemovedException,
          InvalidSchemaEvolutionException, NoSuchUserTableException,
          OpenHouseCommitStateUnknownException, RequestValidationFailureException,
          TableCountLimitExceededException, UnsupportedClientOperationException {
    verifyPutTableRequest(TABLE_DTO, null, true);
    Assertions.assertDoesNotThrow(
        () ->
            tablesService.getAclPolicies(
                TABLE_DTO.getDatabaseId(), TABLE_DTO.getTableId(), TEST_USER));

    tablesService.deleteTable(TABLE_DTO.getDatabaseId(), TABLE_DTO.getTableId(), TEST_USER);
  }

  @Test
  public void testGetAclPoliciesOnTableThatDoesNotExist() {
    Assertions.assertThrows(
        NoSuchUserTableException.class,
        () ->
            tablesService.getAclPolicies(
                TABLE_DTO.getDatabaseId(), TABLE_DTO.getTableId(), TEST_USER));
  }

  @Test
  public void testGetAclPoliciesForPrincipalOnTable()
      throws AlreadyExistsException, ClientCapabilityMissingException,
          EntityConcurrentModificationException, HistoricPartitionColumnRemovedException,
          InvalidSchemaEvolutionException, NoSuchUserTableException,
          OpenHouseCommitStateUnknownException, RequestValidationFailureException,
          TableCountLimitExceededException, UnsupportedClientOperationException {
    verifyPutTableRequest(TABLE_DTO, null, true);
    Assertions.assertDoesNotThrow(
        () ->
            tablesService.getAclPolicies(
                TABLE_DTO.getDatabaseId(), TABLE_DTO.getTableId(), TEST_USER, TEST_USER_PRINCIPAL));

    tablesService.deleteTable(TABLE_DTO.getDatabaseId(), TABLE_DTO.getTableId(), TEST_USER);
  }

  @Test
  public void testGetAclPoliciesForPrincipalOnTableThatDoesNotExist() {
    Assertions.assertThrows(
        NoSuchUserTableException.class,
        () ->
            tablesService.getAclPolicies(
                TABLE_DTO.getDatabaseId(), TABLE_DTO.getTableId(), TEST_USER, TEST_USER_PRINCIPAL));
  }

  @Test
  public void testUpdateAclPoliciesOnUnSharedTable()
      throws AlreadyExistsException, ClientCapabilityMissingException,
          EntityConcurrentModificationException, HistoricPartitionColumnRemovedException,
          InvalidSchemaEvolutionException, NoSuchUserTableException,
          OpenHouseCommitStateUnknownException, RequestValidationFailureException,
          TableCountLimitExceededException, UnsupportedClientOperationException {
    verifyPutTableRequest(TABLE_DTO, null, true);

    Assertions.assertThrows(
        UnsupportedClientOperationException.class,
        () ->
            tablesService.updateAclPolicies(
                TABLE_DTO.getDatabaseId(),
                TABLE_DTO.getTableId(),
                UpdateAclPoliciesRequestBody.builder()
                    .role("AclEditor")
                    .principal("DUMMY_USER")
                    .operation(UpdateAclPoliciesRequestBody.Operation.GRANT)
                    .build(),
                TEST_USER));

    Assertions.assertDoesNotThrow(
        () ->
            tablesService.updateAclPolicies(
                TABLE_DTO.getDatabaseId(),
                TABLE_DTO.getTableId(),
                UpdateAclPoliciesRequestBody.builder()
                    .role("AclEditor")
                    .principal("DUMMY_USER")
                    .operation(UpdateAclPoliciesRequestBody.Operation.REVOKE)
                    .build(),
                TEST_USER));
    tablesService.deleteTable(TABLE_DTO.getDatabaseId(), TABLE_DTO.getTableId(), TEST_USER);
  }

  @Test
  public void testTableTypePropertyOnTable()
      throws AlreadyExistsException, ClientCapabilityMissingException,
          EntityConcurrentModificationException, HistoricPartitionColumnRemovedException,
          InvalidSchemaEvolutionException, NoSuchUserTableException,
          OpenHouseCommitStateUnknownException, RequestValidationFailureException,
          TableCountLimitExceededException, UnsupportedClientOperationException {
    // test if default tableType is used if tableType is not defined
    TableDto tableDtoCopy = TABLE_DTO.toBuilder().tableType(null).build();
    Assertions.assertNull(tableDtoCopy.getTableType());
    TableDto putResultCreate = verifyPutTableRequest(tableDtoCopy, null, true);
    Assertions.assertEquals(putResultCreate.getTableType(), TableType.PRIMARY_TABLE);
    // Read Table
    verifyGetTableRequest(TABLE_DTO.toBuilder().tableType(TableType.PRIMARY_TABLE).build());
    tablesService.deleteTable(TABLE_DTO.getDatabaseId(), TABLE_DTO.getTableId(), TEST_USER);

    for (TableType tableType : TableType.values()) {
      // Create Table
      putResultCreate =
          verifyPutTableRequest(TABLE_DTO.toBuilder().tableType(tableType).build(), null, true);
      Assertions.assertEquals(putResultCreate.getTableType(), tableType);
      // Read Table
      verifyGetTableRequest(TABLE_DTO.toBuilder().tableType(tableType).build());
      tablesService.deleteTable(TABLE_DTO.getDatabaseId(), TABLE_DTO.getTableId(), TEST_USER);
    }
  }

  @Test
  public void testInvalidUpdateTableTypeForExistingTable()
      throws AlreadyExistsException, ClientCapabilityMissingException,
          EntityConcurrentModificationException, HistoricPartitionColumnRemovedException,
          InvalidSchemaEvolutionException, NoSuchUserTableException,
          OpenHouseCommitStateUnknownException, RequestValidationFailureException,
          TableCountLimitExceededException, UnsupportedClientOperationException {
    // Create Table
    TableDto putResultCreate = verifyPutTableRequest(TABLE_DTO, null, true);
    Assertions.assertEquals(putResultCreate.getTableType(), TableType.PRIMARY_TABLE);
    // update table after setting the tableType to REPLICA_TABLE and expect exception
    Assertions.assertThrows(
        UnsupportedClientOperationException.class,
        () ->
            verifyPutTableRequest(
                putResultCreate
                    .toBuilder()
                    .tableType(TableType.REPLICA_TABLE)
                    .stageCreate(false)
                    .build(),
                null,
                false));
    tablesService.deleteTable(TABLE_DTO.getDatabaseId(), TABLE_DTO.getTableId(), TEST_USER);
  }

  @Test
  public void testReplicaTableCreationWithUUIDFromProperties()
      throws AlreadyExistsException, ClientCapabilityMissingException,
          EntityConcurrentModificationException, HistoricPartitionColumnRemovedException,
          InvalidSchemaEvolutionException, NoSuchUserTableException,
          OpenHouseCommitStateUnknownException, RequestValidationFailureException,
          TableCountLimitExceededException, UnsupportedClientOperationException {
    UUID expectedUUID = UUID.randomUUID();
    TableDto tableDtoCopy =
        TABLE_DTO
            .toBuilder()
            .tableProperties(
                ImmutableMap.of(
                    CatalogConstants.OPENHOUSE_UUID_KEY,
                    expectedUUID.toString(),
                    "openhouse.tableId",
                    "t",
                    "openhouse.databaseId",
                    "db",
                    "openhouse.tableLocation",
                    String.format("/tmp/db/t-%s/metadata.json", expectedUUID)))
            .tableType(TableType.REPLICA_TABLE)
            .build();
    Assertions.assertEquals(tableDtoCopy.getTableType(), TableType.REPLICA_TABLE);
    TableDto putResultCreate = verifyPutTableRequest(tableDtoCopy, null, true);
    Assertions.assertEquals(putResultCreate.getTableType(), TableType.REPLICA_TABLE);
    Assertions.assertEquals(putResultCreate.getTableUUID(), expectedUUID.toString());
    // Read Table
    Assertions.assertEquals(
        expectedUUID.toString(),
        tablesService
            .getTable(tableDtoCopy.getDatabaseId(), tableDtoCopy.getTableId(), TEST_USER)
            .getTableUUID());
    tablesService.deleteTable(tableDtoCopy.getDatabaseId(), TABLE_DTO.getTableId(), TEST_USER);
  }

  /** Test replica table permissions: update requires SYSTEM_ADMIN, delete uses DELETE_TABLE. */
  @Test
  public void testReplicaTableUpdateAndDeletePermissions()
      throws AlreadyExistsException, ClientCapabilityMissingException,
          EntityConcurrentModificationException, HistoricPartitionColumnRemovedException,
          InvalidSchemaEvolutionException, NoSuchUserTableException,
          OpenHouseCommitStateUnknownException, RequestValidationFailureException,
          TableCountLimitExceededException, UnsupportedClientOperationException {
    UUID expectedUUID = UUID.randomUUID();
    TableDto tableDtoCopy =
        TABLE_DTO
            .toBuilder()
            .tableProperties(
                ImmutableMap.of(
                    CatalogConstants.OPENHOUSE_UUID_KEY,
                    expectedUUID.toString(),
                    "openhouse.tableId",
                    TABLE_DTO.getTableId(),
                    "openhouse.databaseId",
                    TABLE_DTO.getDatabaseId(),
                    "openhouse.tableLocation",
                    String.format(
                        "/tmp/%s/%s-%s/metadata.json",
                        TABLE_DTO.getDatabaseId(), TABLE_DTO.getTableId(), expectedUUID)))
            .tableType(TableType.REPLICA_TABLE)
            .build();
    Assertions.assertEquals(tableDtoCopy.getTableType(), TableType.REPLICA_TABLE);
    TableDto putResultCreate = verifyPutTableRequest(tableDtoCopy, null, true);
    Assertions.assertEquals(putResultCreate.getTableType(), TableType.REPLICA_TABLE);
    Assertions.assertEquals(putResultCreate.getTableUUID(), expectedUUID.toString());

    // Deny SYSTEM_ADMIN — update on replica should fail
    Mockito.when(
            authorizationHandler.checkAccessDecision(
                Mockito.any(), Mockito.any(TableDto.class), Mockito.eq(Privileges.SYSTEM_ADMIN)))
        .thenReturn(false);
    Assertions.assertThrows(
        AccessDeniedException.class,
        () -> verifyPutTableRequest(tableDtoCopy, putResultCreate, false));

    // Deny DELETE_TABLE — delete on replica should fail
    Mockito.when(
            authorizationHandler.checkAccessDecision(
                Mockito.any(), Mockito.any(TableDto.class), Mockito.eq(Privileges.DELETE_TABLE)))
        .thenReturn(false);
    Assertions.assertThrows(
        AccessDeniedException.class,
        () ->
            tablesService.deleteTable(
                tableDtoCopy.getDatabaseId(), TABLE_DTO.getTableId(), TEST_USER));

    // Allow DELETE_TABLE — delete on replica should succeed (SYSTEM_ADMIN still denied)
    Mockito.when(
            authorizationHandler.checkAccessDecision(
                Mockito.any(), Mockito.any(TableDto.class), Mockito.eq(Privileges.DELETE_TABLE)))
        .thenReturn(true);
    tablesService.deleteTable(tableDtoCopy.getDatabaseId(), TABLE_DTO.getTableId(), TEST_USER);
  }

  @Test
  public void testPrimaryTableUpdateAsNonSystemAdmin()
      throws AlreadyExistsException, ClientCapabilityMissingException,
          EntityConcurrentModificationException, HistoricPartitionColumnRemovedException,
          InvalidSchemaEvolutionException, OpenHouseCommitStateUnknownException,
          RequestValidationFailureException, TableCountLimitExceededException,
          UnsupportedClientOperationException {
    TableDto tableDtoCopy = TABLE_DTO.toBuilder().build();
    Assertions.assertEquals(tableDtoCopy.getTableType(), TableType.PRIMARY_TABLE);
    TableDto putResultCreate = verifyPutTableRequest(tableDtoCopy, null, true);
    Assertions.assertEquals(putResultCreate.getTableType(), TableType.PRIMARY_TABLE);

    Mockito.when(
            authorizationHandler.checkAccessDecision(
                Mockito.any(), Mockito.any(TableDto.class), Mockito.eq(Privileges.SYSTEM_ADMIN)))
        .thenReturn(false);
    Assertions.assertDoesNotThrow(
        () ->
            tablesService.deleteTable(
                tableDtoCopy.getDatabaseId(), TABLE_DTO.getTableId(), TEST_USER));
  }

  @Test
  public void testSearchTablesWithFieldsRequiresGetTableMetadata()
      throws AlreadyExistsException, ClientCapabilityMissingException,
          EntityConcurrentModificationException, HistoricPartitionColumnRemovedException,
          InvalidSchemaEvolutionException, NoSuchUserTableException,
          OpenHouseCommitStateUnknownException, RequestValidationFailureException,
          TableCountLimitExceededException, UnsupportedClientOperationException {
    TableDto tableDtoCopy = TABLE_DTO.toBuilder().build();
    verifyPutTableRequest(tableDtoCopy, null, true);

    // No fields requested — identifier-only search must succeed regardless of GET_TABLE_METADATA.
    Mockito.when(
            authorizationHandler.checkAccessDecision(
                Mockito.any(),
                Mockito.any(DatabaseDto.class),
                Mockito.eq(Privileges.GET_TABLE_METADATA)))
        .thenReturn(false);
    Assertions.assertDoesNotThrow(
        () ->
            tablesService.searchTables(
                tableDtoCopy.getDatabaseId(), 0, 10, null, Collections.emptyList(), TEST_USER));
    Assertions.assertDoesNotThrow(
        () ->
            tablesService.searchTables(tableDtoCopy.getDatabaseId(), 0, 10, null, null, TEST_USER));

    // Fields requested but GET_TABLE_METADATA denied — must throw.
    Assertions.assertThrows(
        AccessDeniedException.class,
        () ->
            tablesService.searchTables(
                tableDtoCopy.getDatabaseId(),
                0,
                10,
                null,
                Arrays.asList("tableLocation"),
                TEST_USER));

    // Allow GET_TABLE_METADATA — field-projection search now succeeds.
    Mockito.when(
            authorizationHandler.checkAccessDecision(
                Mockito.any(),
                Mockito.any(DatabaseDto.class),
                Mockito.eq(Privileges.GET_TABLE_METADATA)))
        .thenReturn(true);
    Assertions.assertDoesNotThrow(
        () ->
            tablesService.searchTables(
                tableDtoCopy.getDatabaseId(),
                0,
                10,
                null,
                Arrays.asList("tableLocation"),
                TEST_USER));

    tablesService.deleteTable(tableDtoCopy.getDatabaseId(), TABLE_DTO.getTableId(), TEST_USER);
  }

  /** assert lock is created as policy object on createLock call */
  @Test
  public void testCreateLockOnTable()
      throws AlreadyExistsException, ClientCapabilityMissingException,
          EntityConcurrentModificationException, HistoricPartitionColumnRemovedException,
          InvalidSchemaEvolutionException, LockConflictException, NoSuchUserTableException,
          OpenHouseCommitStateUnknownException, RequestValidationFailureException,
          TableCountLimitExceededException, UnsupportedClientOperationException {
    TableDto tableDtoCopy = TABLE_DTO.toBuilder().build();
    verifyPutTableRequest(tableDtoCopy, null, true);
    tablesService.createLock(
        tableDtoCopy.getDatabaseId(),
        tableDtoCopy.getTableId(),
        CreateUpdateLockRequestBody.builder().locked(true).expirationInDays(4).build(),
        TEST_USER);
    TableDto result =
        tablesService.getTable(TABLE_DTO.getDatabaseId(), TABLE_DTO.getTableId(), TEST_USER);
    Assertions.assertTrue(result.getPolicies().getLockState().isLocked());
    Assertions.assertEquals(result.getPolicies().getLockState().getExpirationInDays(), 4);
    // update lock state to false, assert that lock state does not change since create lock should
    // only set it to true
    tablesService.createLock(
        tableDtoCopy.getDatabaseId(),
        tableDtoCopy.getTableId(),
        CreateUpdateLockRequestBody.builder().locked(false).build(),
        TEST_USER);
    TableDto result1 =
        tablesService.getTable(TABLE_DTO.getDatabaseId(), TABLE_DTO.getTableId(), TEST_USER);
    Assertions.assertTrue(result1.getPolicies().getLockState().isLocked());
    tablesService.deleteLock(tableDtoCopy.getDatabaseId(), tableDtoCopy.getTableId(), TEST_USER);
    Assertions.assertDoesNotThrow(
        () ->
            tablesService.deleteTable(
                tableDtoCopy.getDatabaseId(), TABLE_DTO.getTableId(), TEST_USER));
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void conditionalLockConflictsIfCheckedTableIsDropped(boolean recreate)
      throws AlreadyExistsException, ClientCapabilityMissingException,
          EntityConcurrentModificationException, HistoricPartitionColumnRemovedException,
          InvalidSchemaEvolutionException, NoSuchUserTableException,
          OpenHouseCommitStateUnknownException, RequestValidationFailureException,
          TableCountLimitExceededException, UnsupportedClientOperationException {
    TableDto original = verifyPutTableRequest(TABLE_DTO, null, true);
    OpenHouseInternalRepository repository =
        AopTestUtils.getUltimateTargetObject(openHouseInternalRepository);
    AtomicBoolean replaceBeforeSave = new AtomicBoolean(true);
    Mockito.doAnswer(
            invocation -> {
              if (replaceBeforeSave.getAndSet(false)) {
                tablesService.deleteTable(
                    original.getDatabaseId(), original.getTableId(), TEST_USER);
                if (recreate) {
                  verifyPutTableRequest(TABLE_DTO, null, true);
                }
              }
              return invocation.callRealMethod();
            })
        .when(repository)
        .save(Mockito.any(TableDto.class));
    try {
      Assertions.assertThrows(
          EntityConcurrentModificationException.class,
          () ->
              tablesService.createLock(
                  original.getDatabaseId(),
                  original.getTableId(),
                  CreateUpdateLockRequestBody.builder()
                      .locked(true)
                      .reason(LockReason.SYSTEM_ONLY)
                      .expectedTableUUID(original.getTableUUID())
                      .expectedCreationTime(original.getCreationTime())
                      .build(),
                  TEST_USER));
      Assertions.assertFalse(replaceBeforeSave.get());
      if (recreate) {
        TableDto replacement =
            tablesService.getTable(original.getDatabaseId(), original.getTableId(), TEST_USER);
        Assertions.assertNotEquals(original.getTableUUID(), replacement.getTableUUID());
        Assertions.assertNull(replacement.getPolicies().getLockState());
      } else {
        Assertions.assertFalse(
            tablesService.tableExists(original.getDatabaseId(), original.getTableId()));
      }
    } finally {
      Mockito.doCallRealMethod().when(repository).save(Mockito.any(TableDto.class));
      if (tablesService.tableExists(original.getDatabaseId(), original.getTableId())) {
        tablesService.deleteTable(original.getDatabaseId(), original.getTableId(), TEST_USER);
      }
    }
  }

  /** assert lock is created as policy object on createLock call */
  @Test
  public void testDeleteLockOnTable()
      throws AlreadyExistsException, ClientCapabilityMissingException,
          EntityConcurrentModificationException, HistoricPartitionColumnRemovedException,
          InvalidSchemaEvolutionException, LockConflictException, NoSuchUserTableException,
          OpenHouseCommitStateUnknownException, RequestValidationFailureException,
          TableCountLimitExceededException, UnsupportedClientOperationException {
    TableDto tableDtoCopy = TABLE_DTO.toBuilder().build();
    verifyPutTableRequest(tableDtoCopy, null, true);
    tablesService.createLock(
        tableDtoCopy.getDatabaseId(),
        tableDtoCopy.getTableId(),
        CreateUpdateLockRequestBody.builder().locked(true).expirationInDays(4).build(),
        TEST_USER);
    TableDto result =
        tablesService.getTable(TABLE_DTO.getDatabaseId(), TABLE_DTO.getTableId(), TEST_USER);
    Assertions.assertTrue(result.getPolicies().getLockState().isLocked());
    Assertions.assertEquals(result.getPolicies().getLockState().getExpirationInDays(), 4);
    // update lock state to false, assert that lock state does not change since create lock should
    // only set it to true
    tablesService.deleteLock(tableDtoCopy.getDatabaseId(), tableDtoCopy.getTableId(), TEST_USER);
    TableDto result1 =
        tablesService.getTable(TABLE_DTO.getDatabaseId(), TABLE_DTO.getTableId(), TEST_USER);
    Assertions.assertNull(result1.getPolicies().getLockState());

    Assertions.assertDoesNotThrow(
        () ->
            tablesService.deleteTable(
                tableDtoCopy.getDatabaseId(), TABLE_DTO.getTableId(), TEST_USER));
  }

  @Test
  public void testFailedOpsOnLockTable()
      throws AlreadyExistsException, ClientCapabilityMissingException,
          EntityConcurrentModificationException, HistoricPartitionColumnRemovedException,
          InvalidSchemaEvolutionException, LockConflictException, NoSuchUserTableException,
          OpenHouseCommitStateUnknownException, RequestValidationFailureException,
          TableCountLimitExceededException, UnsupportedClientOperationException {
    TableDto tableDtoCopy = TABLE_DTO.toBuilder().build();
    verifyPutTableRequest(tableDtoCopy, null, true);
    tablesService.createLock(
        tableDtoCopy.getDatabaseId(),
        tableDtoCopy.getTableId(),
        CreateUpdateLockRequestBody.builder().locked(true).expirationInDays(4).build(),
        TEST_USER);
    TableDto result =
        tablesService.getTable(TABLE_DTO.getDatabaseId(), TABLE_DTO.getTableId(), TEST_USER);
    Assertions.assertTrue(result.getPolicies().getLockState().isLocked());
    // assert delete on locked table throws UnsupportedOperationException
    UpdateAclPoliciesRequestBody updateAclPoliciesRequestBody =
        UpdateAclPoliciesRequestBody.builder()
            .role("AclEditor")
            .principal("DUMMY_USER")
            .operation(UpdateAclPoliciesRequestBody.Operation.GRANT)
            .build();
    Assertions.assertThrows(
        UnsupportedClientOperationException.class,
        () ->
            tablesService.updateAclPolicies(
                tableDtoCopy.getDatabaseId(),
                TABLE_DTO.getTableId(),
                updateAclPoliciesRequestBody,
                TEST_USER));
    tablesService.deleteLock(tableDtoCopy.getDatabaseId(), tableDtoCopy.getTableId(), TEST_USER);
    Assertions.assertDoesNotThrow(
        () ->
            tablesService.deleteTable(
                tableDtoCopy.getDatabaseId(), TABLE_DTO.getTableId(), TEST_USER));
  }

  @Test
  public void testRenameTable()
      throws AlreadyExistsException, ClientCapabilityMissingException,
          EntityConcurrentModificationException, HistoricPartitionColumnRemovedException,
          InvalidSchemaEvolutionException, NoSuchUserTableException,
          OpenHouseCommitStateUnknownException, RequestValidationFailureException,
          TableCountLimitExceededException, UnsupportedClientOperationException {
    TableDto putResultCreate = verifyPutTableRequest(TABLE_DTO, null, true);
    // Create a table in the same db for conflicts
    TableDto conflictingTable = verifyPutTableRequest(TABLE_DTO_SAME_DB, null, true);

    verifyGetTableRequest(TABLE_DTO);
    verifyGetTableRequest(TABLE_DTO_SAME_DB);

    tablesService.renameTable(
        TABLE_DTO.getDatabaseId(),
        TABLE_DTO.getTableId(),
        TABLE_DTO.getDatabaseId(),
        "renamedTable",
        TEST_USER);

    TableDto renamedTable =
        tablesService.getTable(TABLE_DTO.getDatabaseId(), "renamedTable", TEST_USER);
    Assertions.assertEquals(renamedTable.getTableId(), "renamedTable");
    Assertions.assertEquals(renamedTable.getDatabaseId(), TABLE_DTO.getDatabaseId());
    Assertions.assertEquals(renamedTable.getTableType(), TABLE_DTO.getTableType());
    Assertions.assertEquals(renamedTable.getCreationTime(), putResultCreate.getCreationTime());

    Assertions.assertThrows(
        NoSuchUserTableException.class,
        () -> tablesService.getTable(TABLE_DTO.getDatabaseId(), TABLE_DTO.getTableId(), TEST_USER));

    Assertions.assertThrows(
        AlreadyExistsException.class,
        () ->
            tablesService.renameTable(
                TABLE_DTO.getDatabaseId(),
                "renamedTable",
                TABLE_DTO_SAME_DB.getDatabaseId(),
                TABLE_DTO_SAME_DB.getTableId(),
                TEST_USER));

    tablesService.renameTable(
        TABLE_DTO.getDatabaseId(),
        "renamedTable",
        TABLE_DTO.getDatabaseId(),
        "secondRenamedTable",
        TEST_USER);

    TableDto secondRenamedTable =
        tablesService.getTable(TABLE_DTO.getDatabaseId(), "secondRenamedTable", TEST_USER);
    Assertions.assertEquals(secondRenamedTable.getTableId(), "secondRenamedTable");
    Assertions.assertEquals(
        secondRenamedTable.getCreationTime(), putResultCreate.getCreationTime());
    Assertions.assertThrows(
        NoSuchUserTableException.class,
        () -> tablesService.getTable(TABLE_DTO.getDatabaseId(), "renamedTable", TEST_USER));

    tablesService.deleteTable(TABLE_DTO.getDatabaseId(), "secondRenamedTable", TEST_USER);
    tablesService.deleteTable(
        TABLE_DTO_SAME_DB.getDatabaseId(), TABLE_DTO_SAME_DB.getTableId(), TEST_USER);
  }

  @Test
  public void testSearchSoftDeletedTables() {
    String databaseId = TABLE_DTO.getDatabaseId() + "_searchSoftDeleted_tableServiceTest";
    HouseTable softDeletedTable =
        HouseTable.builder()
            .tableId(TABLE_DTO.getTableId())
            .databaseId(databaseId)
            .tableLocation(TABLE_DTO.getTableLocation())
            .tableVersion(TABLE_DTO.getTableVersion())
            .tableCreator(TABLE_DTO.getTableCreator())
            .lastModifiedTime(TABLE_DTO.getLastModifiedTime())
            .creationTime(TABLE_DTO.getCreationTime())
            .deletedAtMs(System.currentTimeMillis())
            .purgeAfterMs(System.currentTimeMillis())
            .build();

    HouseTable softDeletedTable2 =
        HouseTable.builder()
            .databaseId(databaseId + "_2")
            .deletedAtMs(System.currentTimeMillis())
            .build();

    HouseTablesH2Repository.softDeletedTables.put(
        SoftDeletedTablePrimaryKey.builder()
            .databaseId(databaseId)
            .tableId(TABLE_DTO.getTableId())
            .deletedAtMs(softDeletedTable.getDeletedAtMs())
            .build(),
        softDeletedTable);

    HouseTablesH2Repository.softDeletedTables.put(
        SoftDeletedTablePrimaryKey.builder()
            .databaseId(databaseId + "_2")
            .tableId(TABLE_DTO.getTableId() + "_2")
            .deletedAtMs(softDeletedTable2.getDeletedAtMs())
            .build(),
        softDeletedTable2);

    Page<SoftDeletedTableDto> result =
        tablesService.searchSoftDeletedTables(databaseId, null, 0, 10, null);

    // Verify
    Assertions.assertNotNull(result);
    Assertions.assertEquals(1, result.getContent().size());
    Assertions.assertEquals(TABLE_DTO.getTableId(), result.getContent().get(0).getTableId());
    Assertions.assertEquals(databaseId, result.getContent().get(0).getDatabaseId());
  }

  @Test
  public void testPurgeSoftDeletedTables() {
    String purgeDbId = TABLE_DTO.getDatabaseId() + "_purge";
    HouseTable softDeletedTable =
        HouseTable.builder()
            .tableId(TABLE_DTO.getTableId())
            .databaseId(purgeDbId)
            .tableLocation(TABLE_DTO.getTableLocation())
            .tableVersion(TABLE_DTO.getTableVersion())
            .tableCreator(TABLE_DTO.getTableCreator())
            .lastModifiedTime(TABLE_DTO.getLastModifiedTime())
            .creationTime(TABLE_DTO.getCreationTime())
            .deletedAtMs(System.currentTimeMillis())
            .purgeAfterMs(System.currentTimeMillis())
            .build();

    HouseTablesH2Repository.softDeletedTables.put(
        SoftDeletedTablePrimaryKey.builder()
            .databaseId(purgeDbId)
            .tableId(TABLE_DTO.getTableId())
            .deletedAtMs(softDeletedTable.getDeletedAtMs())
            .build(),
        softDeletedTable);

    Page<SoftDeletedTableDto> result =
        tablesService.searchSoftDeletedTables(purgeDbId, null, 0, 10, null);
    Assertions.assertNotNull(result);
    Assertions.assertEquals(1, result.getContent().size());
    Assertions.assertEquals(TABLE_DTO.getTableId(), result.getContent().get(0).getTableId());
    Assertions.assertEquals(purgeDbId, result.getContent().get(0).getDatabaseId());

    long purgeAfterMs = System.currentTimeMillis() + 1000;
    // Purge soft deleted table
    tablesService.purgeSoftDeletedTables(
        purgeDbId, TABLE_DTO.getTableId(), purgeAfterMs, TEST_USER);
    result = tablesService.searchSoftDeletedTables(purgeDbId, null, 0, 10, null);
    Assertions.assertNotNull(result);
    Assertions.assertEquals(0, result.getContent().size());
  }

  @Test
  public void testRestoreTable() throws AlreadyExistsException, TableCountLimitExceededException {
    String restoreDbId = TABLE_DTO.getDatabaseId() + "_restore";
    long deletedAtMs = System.currentTimeMillis();

    HouseTable softDeletedTable =
        HouseTable.builder()
            .tableId(TABLE_DTO.getTableId())
            .databaseId(restoreDbId)
            .tableLocation(TABLE_DTO.getTableLocation())
            .tableVersion(TABLE_DTO.getTableVersion())
            .tableCreator(TABLE_DTO.getTableCreator())
            .lastModifiedTime(TABLE_DTO.getLastModifiedTime())
            .creationTime(TABLE_DTO.getCreationTime())
            .deletedAtMs(deletedAtMs)
            .purgeAfterMs(System.currentTimeMillis() + 86400000) // 1 day from now
            .build();

    HouseTablesH2Repository.softDeletedTables.put(
        SoftDeletedTablePrimaryKey.builder()
            .databaseId(restoreDbId)
            .tableId(TABLE_DTO.getTableId())
            .deletedAtMs(deletedAtMs)
            .build(),
        softDeletedTable);

    Page<SoftDeletedTableDto> result =
        tablesService.searchSoftDeletedTables(restoreDbId, null, 0, 10, null);
    Assertions.assertNotNull(result);
    Assertions.assertEquals(1, result.getContent().size());
    Assertions.assertEquals(TABLE_DTO.getTableId(), result.getContent().get(0).getTableId());
    Assertions.assertEquals(restoreDbId, result.getContent().get(0).getDatabaseId());

    // Restore the table
    tablesService.restoreTable(restoreDbId, TABLE_DTO.getTableId(), deletedAtMs, TEST_USER);

    // Validate the table is restored by checking it's no longer in soft deleted tables
    result = tablesService.searchSoftDeletedTables(restoreDbId, null, 0, 10, null);
    Assertions.assertNotNull(result);
    Assertions.assertEquals(0, result.getContent().size());
  }

  @Test
  public void testRestoreTableNotFound() {
    String nonExistentDbId = TABLE_DTO.getDatabaseId() + "_nonexistent";
    long deletedAtMs = System.currentTimeMillis();

    // Try to restore a table that doesn't exist in soft deleted tables
    Assertions.assertThrows(
        NoSuchSoftDeletedUserTableException.class,
        () ->
            tablesService.restoreTable(
                nonExistentDbId, "nonexistent_table", deletedAtMs, TEST_USER));
  }
}
