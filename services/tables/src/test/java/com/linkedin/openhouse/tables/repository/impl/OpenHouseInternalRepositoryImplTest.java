package com.linkedin.openhouse.tables.repository.impl;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.linkedin.openhouse.cluster.configs.ClusterProperties;
import com.linkedin.openhouse.common.exception.InvalidSchemaEvolutionException;
import com.linkedin.openhouse.common.metrics.MetricsConstant;
import com.linkedin.openhouse.internal.catalog.CatalogConstants;
import com.linkedin.openhouse.internal.catalog.OpenHouseInternalCatalog;
import com.linkedin.openhouse.internal.catalog.mapper.HouseTableSerdeUtils;
import com.linkedin.openhouse.internal.catalog.model.HouseTable;
import com.linkedin.openhouse.tables.common.TableType;
import com.linkedin.openhouse.tables.dto.mapper.iceberg.PoliciesSpecMapper;
import com.linkedin.openhouse.tables.model.TableDto;
import com.linkedin.openhouse.tables.model.TableDtoPrimaryKey;
import com.linkedin.openhouse.tables.repository.PreservedKeyChecker;
import com.linkedin.openhouse.tables.repository.SchemaValidator;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SchemaParser;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.UpdateProperties;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;

@ExtendWith(MockitoExtension.class)
@MockitoSettings(strictness = Strictness.LENIENT)
public class OpenHouseInternalRepositoryImplTest {

  @Mock private PoliciesSpecMapper policiesMapper;
  @Mock private MeterRegistry meterRegistry;
  @Mock private ClusterProperties clusterProperties;
  @Mock private PreservedKeyChecker preservedKeyChecker;
  @Mock private OpenHouseInternalCatalog catalog;
  @Mock private SchemaValidator schemaValidator;

  @InjectMocks private OpenHouseInternalRepositoryImpl openHouseInternalRepository;

  private static final String DB_ID = "db";
  private static final String TABLE_ID = "table";
  private static final String SCHEMA_JSON =
      "{\"type\":\"struct\",\"fields\":[{\"id\":1,\"name\":\"id\",\"required\":true,\"type\":\"string\"}]}";

  @BeforeEach
  void setUp() {
    when(meterRegistry.counter(anyString())).thenReturn(mock(Counter.class));
    when(preservedKeyChecker.allowKeyInCreation(anyString(), any())).thenReturn(true);
    when(policiesMapper.toPoliciesJsonString(any())).thenReturn("{}");
    when(clusterProperties.getClusterIcebergWriteFormatDefault()).thenReturn("parquet");
  }

  @Test
  void deleteByIdForwardsActingPrincipalToCatalog() {
    TableDtoPrimaryKey key =
        TableDtoPrimaryKey.builder().databaseId(DB_ID).tableId(TABLE_ID).build();
    String actingPrincipal = "dropper";

    openHouseInternalRepository.deleteById(key, actingPrincipal);

    verify(catalog).dropTable(TableIdentifier.of(DB_ID, TABLE_ID), true, actingPrincipal);
  }

  @Test
  void deleteByIdWithoutPrincipalKeepsIcebergEntrypoint() {
    TableDtoPrimaryKey key =
        TableDtoPrimaryKey.builder().databaseId(DB_ID).tableId(TABLE_ID).build();

    openHouseInternalRepository.deleteById(key);

    verify(catalog).dropTable(TableIdentifier.of(DB_ID, TABLE_ID), true);
  }

  @Test
  void testComputePropsForTableCreation_DefaultMetadataVersions() {
    int clusterDefaultMaxMetadataVersions = 10;
    when(clusterProperties.getClusterIcebergWriteMetadataPreviousVersionsMax())
        .thenReturn(clusterDefaultMaxMetadataVersions);
    when(clusterProperties.isClusterIcebergWriteMetadataDeleteAfterCommitEnabled())
        .thenReturn(true);
    when(clusterProperties.getClusterIcebergFormatVersion()).thenReturn(2);

    TableDto tableDto = createTableDto(new HashMap<>());
    Map<String, String> actualProps =
        openHouseInternalRepository.computePropsForTableCreation(tableDto);

    Assertions.assertEquals(
        String.valueOf(clusterDefaultMaxMetadataVersions),
        actualProps.get(TableProperties.METADATA_PREVIOUS_VERSIONS_MAX));
  }

  @Test
  void testComputePropsForTableCreation_UserProvidedMetadataVersions() {
    int clusterDefaultMaxMetadataVersions = 10;
    String userProvidedMaxMetadataVersions = "5";

    // Although cluster property is mocked, it shouldn't be used for the key
    when(clusterProperties.isClusterIcebergWriteMetadataDeleteAfterCommitEnabled())
        .thenReturn(true);
    when(clusterProperties.getClusterIcebergFormatVersion()).thenReturn(2);

    Map<String, String> userProps = new HashMap<>();
    userProps.put(TableProperties.METADATA_PREVIOUS_VERSIONS_MAX, userProvidedMaxMetadataVersions);
    TableDto tableDto = createTableDto(userProps);

    Map<String, String> actualProps =
        openHouseInternalRepository.computePropsForTableCreation(tableDto);

    Assertions.assertEquals(
        userProvidedMaxMetadataVersions,
        actualProps.get(TableProperties.METADATA_PREVIOUS_VERSIONS_MAX));
  }

  @Test
  void testComputePropsForTableCreation_ClusterOrcCompressionCodec() {
    when(clusterProperties.getClusterIcebergWriteOrcCompressionCodec()).thenReturn("zstd");

    TableDto tableDto = createTableDto(new HashMap<>());
    Map<String, String> actualProps =
        openHouseInternalRepository.computePropsForTableCreation(tableDto);

    Assertions.assertEquals("zstd", actualProps.get(TableProperties.ORC_COMPRESSION));
  }

  @Test
  void testComputePropsForTableCreation_UserProvidedOrcCompressionCodecWins() {
    // Cluster default is set but the user-provided value should take precedence.
    when(clusterProperties.getClusterIcebergWriteOrcCompressionCodec()).thenReturn("zstd");

    Map<String, String> userProps = new HashMap<>();
    userProps.put(TableProperties.ORC_COMPRESSION, "snappy");
    TableDto tableDto = createTableDto(userProps);

    Map<String, String> actualProps =
        openHouseInternalRepository.computePropsForTableCreation(tableDto);

    Assertions.assertEquals("snappy", actualProps.get(TableProperties.ORC_COMPRESSION));
  }

  @Test
  void testComputePropsForTableCreation_NoOrcCompressionCodecWhenClusterUnset() {
    // When the cluster does not configure a codec, the property should not be set.
    when(clusterProperties.getClusterIcebergWriteOrcCompressionCodec()).thenReturn(null);

    TableDto tableDto = createTableDto(new HashMap<>());
    Map<String, String> actualProps =
        openHouseInternalRepository.computePropsForTableCreation(tableDto);

    Assertions.assertFalse(actualProps.containsKey(TableProperties.ORC_COMPRESSION));
  }

  @Test
  void testComputePropsForTableCreation_tableLocation() {
    TableDto tableDto = createTableDto(new HashMap<>());
    tableDto = tableDto.toBuilder().tableLocation("file:///data/openhouse/db/table").build();

    Map<String, String> actualProps =
        openHouseInternalRepository.computePropsForTableCreation(tableDto);

    Assertions.assertEquals(
        "/data/openhouse/db/table",
        actualProps.get(HouseTableSerdeUtils.getCanonicalFieldName("tableLocation")));
  }

  @Test
  void findTableRefByIdReturnsPartialTableDto() {
    HouseTable row =
        HouseTable.builder()
            .databaseId(DB_ID)
            .tableId(TABLE_ID)
            .tableUUID("uuid-1")
            .tableLocation("/base/db/table-uuid-1/00001-x.metadata.json")
            .build();
    when(catalog.findHouseTable(TableIdentifier.of(DB_ID, TABLE_ID))).thenReturn(Optional.of(row));

    Optional<TableDto> result =
        openHouseInternalRepository.findTableRefById(
            TableDtoPrimaryKey.builder().databaseId(DB_ID).tableId(TABLE_ID).build());

    Assertions.assertTrue(result.isPresent());
    TableDto dto = result.get();
    Assertions.assertEquals(DB_ID, dto.getDatabaseId());
    Assertions.assertEquals(TABLE_ID, dto.getTableId());
    Assertions.assertEquals("uuid-1", dto.getTableUUID());
    Assertions.assertEquals("/base/db/table-uuid-1/00001-x.metadata.json", dto.getTableLocation());
    // Fields not populated by the table-ref lookup should be null/default.
    Assertions.assertNull(dto.getSchema());
    Assertions.assertNull(dto.getTableCreator());
  }

  @Test
  void findTableRefByIdReturnsEmptyWhenHouseTableMissing() {
    when(catalog.findHouseTable(any(TableIdentifier.class))).thenReturn(Optional.empty());

    Optional<TableDto> result =
        openHouseInternalRepository.findTableRefById(
            TableDtoPrimaryKey.builder().databaseId(DB_ID).tableId(TABLE_ID).build());

    Assertions.assertFalse(result.isPresent());
  }

  @Test
  void doUpdateSchemaIfNeededWrapsValidatorIllegalArgumentExceptionAndIncrementsMetric() {
    Schema tableSchema = new Schema(Types.NestedField.required(1, "id", Types.StringType.get()));
    Schema writeSchema = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));
    TableDto tableDto =
        TableDto.builder()
            .databaseId(DB_ID)
            .tableId(TABLE_ID)
            .tableUri("db.table")
            .schema(SchemaParser.toJson(writeSchema))
            .build();
    Counter invalidSchemaCounter = mock(Counter.class);
    when(meterRegistry.counter(MetricsConstant.REPO_TABLE_INVALID_SCHEMA_EVOLUTION))
        .thenReturn(invalidSchemaCounter);
    doThrow(new IllegalArgumentException("incompatible type"))
        .when(schemaValidator)
        .validateWriteSchema(
            eq(tableSchema), argThat(schema -> schema.sameSchema(writeSchema)), eq("db.table"));
    UpdateProperties updateProperties = mock(UpdateProperties.class);

    InvalidSchemaEvolutionException thrown =
        Assertions.assertThrows(
            InvalidSchemaEvolutionException.class,
            () ->
                openHouseInternalRepository.doUpdateSchemaIfNeeded(
                    writeSchema, tableSchema, tableDto, updateProperties));

    Assertions.assertTrue(thrown.getMessage().contains("incompatible type"));
    verify(invalidSchemaCounter).increment();
    verifyNoInteractions(updateProperties);
  }

  @Test
  void doUpdateSchemaIfNeededWrapsValidatorInvalidSchemaEvolutionExceptionAndIncrementsMetric() {
    Schema tableSchema = new Schema(Types.NestedField.required(1, "id", Types.StringType.get()));
    Schema writeSchema =
        new Schema(Types.NestedField.required(1, "user_id", Types.StringType.get()));
    TableDto tableDto =
        TableDto.builder()
            .databaseId(DB_ID)
            .tableId(TABLE_ID)
            .tableUri("db.table")
            .schema(SchemaParser.toJson(writeSchema))
            .build();
    Counter invalidSchemaCounter = mock(Counter.class);
    when(meterRegistry.counter(MetricsConstant.REPO_TABLE_INVALID_SCHEMA_EVOLUTION))
        .thenReturn(invalidSchemaCounter);
    doThrow(
            new InvalidSchemaEvolutionException(
                "db.table",
                writeSchema.toString(),
                tableSchema.toString(),
                "Column[id] not found in newSchema"))
        .when(schemaValidator)
        .validateWriteSchema(
            eq(tableSchema), argThat(schema -> schema.sameSchema(writeSchema)), eq("db.table"));
    UpdateProperties updateProperties = mock(UpdateProperties.class);

    InvalidSchemaEvolutionException thrown =
        Assertions.assertThrows(
            InvalidSchemaEvolutionException.class,
            () ->
                openHouseInternalRepository.doUpdateSchemaIfNeeded(
                    writeSchema, tableSchema, tableDto, updateProperties));

    Assertions.assertTrue(thrown.getMessage().contains("Column[id] not found in newSchema"));
    verify(invalidSchemaCounter).increment();
    verifyNoInteractions(updateProperties);
  }

  @Test
  void doUpdateSchemaIfNeededPropagatesUnexpectedValidatorExceptionDirectly() {
    Schema tableSchema = new Schema(Types.NestedField.required(1, "id", Types.StringType.get()));
    Schema writeSchema =
        new Schema(
            Types.NestedField.required(1, "id", Types.StringType.get()),
            Types.NestedField.optional(2, "name", Types.StringType.get()));
    TableDto tableDto =
        TableDto.builder()
            .databaseId(DB_ID)
            .tableId(TABLE_ID)
            .tableUri("db.table")
            .schema(SchemaParser.toJson(writeSchema))
            .build();
    Counter invalidSchemaCounter = mock(Counter.class);
    when(meterRegistry.counter(MetricsConstant.REPO_TABLE_INVALID_SCHEMA_EVOLUTION))
        .thenReturn(invalidSchemaCounter);
    IllegalStateException validatorFailure =
        new IllegalStateException("unexpected validator failure");
    doThrow(validatorFailure)
        .when(schemaValidator)
        .validateWriteSchema(
            eq(tableSchema), argThat(schema -> schema.sameSchema(writeSchema)), eq("db.table"));
    UpdateProperties updateProperties = mock(UpdateProperties.class);

    IllegalStateException thrown =
        Assertions.assertThrows(
            IllegalStateException.class,
            () ->
                openHouseInternalRepository.doUpdateSchemaIfNeeded(
                    writeSchema, tableSchema, tableDto, updateProperties));

    Assertions.assertSame(validatorFailure, thrown);
    verify(invalidSchemaCounter, never()).increment();
    verifyNoInteractions(updateProperties);
  }

  @Test
  void doUpdateSchemaIfNeededPropagatesUpdatePropertiesFailureDirectly() {
    Schema tableSchema = new Schema(Types.NestedField.required(1, "id", Types.StringType.get()));
    Schema writeSchema =
        new Schema(
            Types.NestedField.required(1, "id", Types.StringType.get()),
            Types.NestedField.optional(2, "name", Types.StringType.get()));
    TableDto tableDto =
        TableDto.builder()
            .databaseId(DB_ID)
            .tableId(TABLE_ID)
            .tableUri("db.table")
            .schema(SchemaParser.toJson(writeSchema))
            .build();
    Counter invalidSchemaCounter = mock(Counter.class);
    when(meterRegistry.counter(MetricsConstant.REPO_TABLE_INVALID_SCHEMA_EVOLUTION))
        .thenReturn(invalidSchemaCounter);
    UpdateProperties updateProperties = mock(UpdateProperties.class);
    IllegalStateException propertyFailure = new IllegalStateException("update properties failed");
    when(updateProperties.set(eq(CatalogConstants.EVOLVED_SCHEMA_KEY), anyString()))
        .thenThrow(propertyFailure);

    IllegalStateException thrown =
        Assertions.assertThrows(
            IllegalStateException.class,
            () ->
                openHouseInternalRepository.doUpdateSchemaIfNeeded(
                    writeSchema, tableSchema, tableDto, updateProperties));

    Assertions.assertSame(propertyFailure, thrown);
    verify(schemaValidator)
        .validateWriteSchema(
            eq(tableSchema), argThat(schema -> schema.sameSchema(writeSchema)), eq("db.table"));
    verify(invalidSchemaCounter, never()).increment();
  }

  @Test
  void doUpdateSchemaIfNeededPropagatesIntermediateSchemaFailureDirectly() {
    Schema tableSchema = new Schema(Types.NestedField.required(1, "id", Types.StringType.get()));
    Schema writeSchema =
        new Schema(
            Types.NestedField.required(1, "id", Types.StringType.get()),
            Types.NestedField.optional(2, "name", Types.StringType.get()));
    TableDto tableDto =
        TableDto.builder()
            .databaseId(DB_ID)
            .tableId(TABLE_ID)
            .tableUri("db.table")
            .schema(SchemaParser.toJson(writeSchema))
            .newIntermediateSchemas(Collections.singletonList(SchemaParser.toJson(writeSchema)))
            .build();
    Counter invalidSchemaCounter = mock(Counter.class);
    when(meterRegistry.counter(MetricsConstant.REPO_TABLE_INVALID_SCHEMA_EVOLUTION))
        .thenReturn(invalidSchemaCounter);
    UpdateProperties updateProperties = mock(UpdateProperties.class);
    IllegalStateException intermediateFailure =
        new IllegalStateException("intermediate schema write failed");
    when(updateProperties.set(eq(CatalogConstants.INTERMEDIATE_SCHEMAS_KEY), anyString()))
        .thenThrow(intermediateFailure);

    IllegalStateException thrown =
        Assertions.assertThrows(
            IllegalStateException.class,
            () ->
                openHouseInternalRepository.doUpdateSchemaIfNeeded(
                    writeSchema, tableSchema, tableDto, updateProperties));

    Assertions.assertSame(intermediateFailure, thrown);
    verify(schemaValidator)
        .validateWriteSchema(
            eq(tableSchema), argThat(schema -> schema.sameSchema(writeSchema)), eq("db.table"));
    verify(invalidSchemaCounter, never()).increment();
  }

  private TableDto createTableDto(Map<String, String> properties) {
    return TableDto.builder()
        .databaseId(DB_ID)
        .tableId(TABLE_ID)
        .schema(SCHEMA_JSON)
        .tableProperties(properties)
        .tableVersion("v1")
        .tableType(TableType.PRIMARY_TABLE)
        .build();
  }
}
