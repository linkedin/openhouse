package com.linkedin.openhouse.tables.repository.impl;

import static com.linkedin.openhouse.internal.catalog.CatalogConstants.*;
import static com.linkedin.openhouse.internal.catalog.mapper.HouseTableSerdeUtils.*;
import static com.linkedin.openhouse.internal.catalog.mapper.HouseTableSerdeUtils.getCanonicalFieldName;
import static com.linkedin.openhouse.tables.repository.impl.InternalRepositoryUtils.*;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.Iterators;
import com.google.common.collect.Maps;
import com.google.gson.GsonBuilder;
import com.linkedin.openhouse.cluster.configs.ClusterProperties;
import com.linkedin.openhouse.cluster.storage.StorageManager;
import com.linkedin.openhouse.cluster.storage.selector.StorageSelector;
import com.linkedin.openhouse.common.api.spec.TableUri;
import com.linkedin.openhouse.common.api.validator.ValidatorConstants;
import com.linkedin.openhouse.common.exception.AlreadyExistsException;
import com.linkedin.openhouse.common.exception.HistoricPartitionColumnRemovedException;
import com.linkedin.openhouse.common.exception.InvalidSchemaEvolutionException;
import com.linkedin.openhouse.common.exception.RequestValidationFailureException;
import com.linkedin.openhouse.common.exception.TableCountLimitExceededException;
import com.linkedin.openhouse.common.exception.UnsupportedClientOperationException;
import com.linkedin.openhouse.common.metrics.MetricsConstant;
import com.linkedin.openhouse.common.schema.IcebergSchemaHelper;
import com.linkedin.openhouse.internal.catalog.CatalogConstants;
import com.linkedin.openhouse.internal.catalog.OpenHouseInternalCatalog;
import com.linkedin.openhouse.internal.catalog.ReplicaSchemaHistory;
import com.linkedin.openhouse.internal.catalog.SnapshotsUtil;
import com.linkedin.openhouse.internal.catalog.fileio.FileIOManager;
import com.linkedin.openhouse.internal.catalog.model.HouseTable;
import com.linkedin.openhouse.internal.catalog.model.SoftDeletedTableDto;
import com.linkedin.openhouse.internal.catalog.model.SoftDeletedTablePrimaryKey;
import com.linkedin.openhouse.tables.api.spec.v0.request.components.Policies;
import com.linkedin.openhouse.tables.api.validator.impl.RetentionPolicySpecValidator;
import com.linkedin.openhouse.tables.common.TableType;
import com.linkedin.openhouse.tables.dto.mapper.TablesMapper;
import com.linkedin.openhouse.tables.dto.mapper.iceberg.PartitionSpecMapper;
import com.linkedin.openhouse.tables.dto.mapper.iceberg.PoliciesSpecMapper;
import com.linkedin.openhouse.tables.dto.mapper.iceberg.TableTypeMapper;
import com.linkedin.openhouse.tables.model.TableDto;
import com.linkedin.openhouse.tables.model.TableDtoPrimaryKey;
import com.linkedin.openhouse.tables.repository.OpenHouseInternalRepository;
import com.linkedin.openhouse.tables.repository.PreservedKeyChecker;
import com.linkedin.openhouse.tables.repository.SchemaValidator;
import com.linkedin.openhouse.tables.toggle.TableFeatureToggle;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.opentelemetry.instrumentation.annotations.WithSpan;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.annotation.PostConstruct;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.collections.CollectionUtils;
import org.apache.commons.collections.MapUtils;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.BaseTransaction;
import org.apache.iceberg.PartitionField;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SchemaParser;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.SortOrderParser;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.Transaction;
import org.apache.iceberg.UpdateProperties;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Pageable;
import org.springframework.data.domain.Sort;
import org.springframework.stereotype.Component;

/**
 * Implementation for Repository that uses Iceberg Catalog to store or retrieve Iceberg table TODO:
 * Unit test for this class
 */
@Component
@Slf4j
public class OpenHouseInternalRepositoryImpl implements OpenHouseInternalRepository {

  private static final String TABLE_TYPE_KEY = "tableType";
  private static final String CLUSTER_ID = "clusterId";
  private static final long DEFAULT_MAX_REFERENCE_AGE_MILLIS = TimeUnit.DAYS.toMillis(7);
  private static final String BYPASS_TABLE_COUNT_LIMIT = "bypass_table_count_limit";

  @Autowired OpenHouseInternalCatalog catalog;

  @Autowired TablesMapper mapper;

  @Autowired private PoliciesSpecMapper policiesMapper;

  @Autowired private TablePolicyManager tablePolicyManager;

  @Autowired PartitionSpecMapper partitionSpecMapper;

  @Autowired TableTypeMapper tableTypeMapper;

  @Autowired FileIOManager fileIOManager;

  @Autowired StorageManager storageManager;

  @Autowired StorageSelector storageSelector;

  @Autowired MeterRegistry meterRegistry;

  @Autowired SchemaValidator schemaValidator;

  @Autowired ClusterProperties clusterProperties;

  @Autowired PreservedKeyChecker preservedKeyChecker;

  @Autowired RetentionPolicySpecValidator retentionPolicySpecValidator;

  @Autowired TableFeatureToggle tableFeatureToggle;

  /** Latest live-table count per database, read by that database's gauge. */
  private final Map<String, Long> databaseTableCounts = new ConcurrentHashMap<>();

  @WithSpan("InternalRepository.save")
  @Timed(metricKey = MetricsConstant.REPO_TABLE_SAVE_TIME)
  @Override
  public TableDto save(TableDto tableDto) {
    long startTime = System.currentTimeMillis();
    TableIdentifier tableIdentifier =
        TableIdentifier.of(tableDto.getDatabaseId(), tableDto.getTableId());
    Table table;
    Schema writeSchema = IcebergSchemaHelper.getSchemaFromSchemaJson(tableDto.getSchema());
    // One neutral occupancy read before any allocation: reject a foreign (non-TABLE) occupant
    // such as a view here; the House Table write arbitrates a same-name table.
    Optional<HouseTable> occupant = catalog.findEntityById(tableIdentifier);
    if (occupant.isPresent() && !ENTITY_TYPE_TABLE.equals(occupant.get().getEntityType())) {
      throw new AlreadyExistsException(
          occupant.get().getEntityType(), tableDto.getDatabaseId() + "." + tableDto.getTableId());
    }
    if (!occupant.isPresent()) {
      if (tableDto.isConditionalLock()) {
        throw new CommitFailedException(
            "Table %s disappeared before the lock was saved", tableIdentifier);
      }
      creationEligibilityCheck(tableDto);
      PartitionSpec partitionSpec = partitionSpecMapper.toPartitionSpec(tableDto);
      log.info(
          "Creating a new user table: {} with schema: {} and partitionSpec: {}",
          tableIdentifier,
          writeSchema,
          partitionSpec);
      Map<String, String> tableProps = computePropsForTableCreation(tableDto);
      tablePolicyManager.managePoliciesOnCreateIfNeeded(tableDto);
      String tableLocation =
          storageSelector
              .selectStorage(tableDto.getDatabaseId(), tableDto.getTableId())
              .allocateTableLocation(
                  tableDto.getDatabaseId(),
                  tableDto.getTableId(),
                  tableDto.getTableUUID(),
                  tableDto.getTableCreator(),
                  tableProps);
      SortOrder sortOrder = getIcebergSortOrder(tableDto, writeSchema);
      table =
          createTable(
              tableIdentifier, writeSchema, partitionSpec, tableLocation, tableProps, sortOrder);
      meterRegistry.counter(MetricsConstant.REPO_TABLE_CREATED_CTR).increment();
      log.info(
          "create for table {} took {} ms",
          tableIdentifier,
          System.currentTimeMillis() - startTime);
    } else if (tableDto.isStageReplace() || tableDto.isReplaceCommit()) {
      validateReplaceTable(tableIdentifier, writeSchema);
      // Policies are governance metadata (retention, sharing, PII column tags, replication,
      // history, lock) that must survive a replace. Merge the existing table's policies with the
      // request's so RTAS consistently merges properties.
      tableDto = mergePoliciesFromExistingTable(tableIdentifier, tableDto);
      validateRetentionPolicyForReplace(tableDto);
      PartitionSpec partitionSpec = partitionSpecMapper.toPartitionSpec(tableDto);
      log.info(
          "Replacing a user table: {} with schema: {} and partitionSpec: {}",
          tableIdentifier,
          writeSchema,
          partitionSpec);
      Map<String, String> tableProps = computePropsForTableCreation(tableDto);
      tablePolicyManager.managePoliciesOnCreateIfNeeded(tableDto);
      SortOrder sortOrder = getIcebergSortOrder(tableDto, writeSchema);
      String metadataLocation = tableProps.get(getCanonicalFieldName("tableLocation"));
      String tableLocation = metadataLocation.substring(0, metadataLocation.lastIndexOf("/"));
      table =
          replaceTable(
              tableIdentifier, writeSchema, partitionSpec, tableLocation, tableProps, sortOrder);
      log.info(
          "replace for table {} took {} ms",
          tableIdentifier,
          System.currentTimeMillis() - startTime);
    } else {
      try {
        table = catalog.loadTable(tableIdentifier);
      } catch (NoSuchTableException e) {
        if (tableDto.isConditionalLock()) {
          throw new CommitFailedException(
              e, "Table %s disappeared before the lock was saved", tableIdentifier);
        }
        throw e;
      }
      Transaction transaction = table.newTransaction();
      updateEligibilityCheck(table, tableDto);

      UpdateProperties updateProperties = transaction.updateProperties();
      boolean schemaUpdated =
          isReplicaSyncCommit(table, tableDto)
              ? doSyncReplicaSchemasIfNeeded(writeSchema, table, tableDto, updateProperties)
              : doUpdateSchemaIfNeeded(writeSchema, table.schema(), tableDto, updateProperties);
      boolean propsUpdated = doUpdateUserPropsIfNeeded(updateProperties, tableDto, table);
      boolean snapshotsUpdated = doUpdateSnapshotsIfNeeded(updateProperties, tableDto);
      boolean policiesUpdated =
          tablePolicyManager.managePoliciesOnUpdateIfNeeded(
              updateProperties, tableDto, table.properties());
      boolean sortOrderUpdated =
          doUpdateSortOrderIfNeeded(updateProperties, tableDto, table, writeSchema);
      // TODO remove tableTypeAdded after all existing tables have been back-filled to have a
      // tableType
      boolean tableTypeAdded = checkIfTableTypeAdded(updateProperties, table.properties());
      if (tableDto.isConditionalLock()) {
        updateProperties.set(CONDITIONAL_LOCK_KEY, "true");
      }
      updateProperties.set(COMMIT_KEY, tableDto.getTableVersion()).commit();
      // this relies on forked iceberg-core to use this property for building the base transaction
      // retryer
      // default iceberg behavior will use the hdfs base metadata to derive the base transaction
      // retryer
      String desiredCommitRetries =
          tableDto.getTableProperties() != null
                  && tableDto.getTableProperties().containsKey(TableProperties.COMMIT_NUM_RETRIES)
              ? tableDto.getTableProperties().get(TableProperties.COMMIT_NUM_RETRIES)
              : table.properties().get(TableProperties.COMMIT_NUM_RETRIES);
      overrideProperty(
          updateProperties, desiredCommitRetries, TableProperties.COMMIT_NUM_RETRIES, "0");

      // No new metadata.json shall be generated if nothing changed.
      if (schemaUpdated
          || propsUpdated
          || snapshotsUpdated
          || policiesUpdated
          || sortOrderUpdated
          || tableTypeAdded) {
        transaction.commitTransaction();
        meterRegistry.counter(MetricsConstant.REPO_TABLE_UPDATED_CTR).increment();
      }
      log.info(
          "update for table {} took {} ms",
          tableIdentifier,
          System.currentTimeMillis() - startTime);
    }
    return convertToTableDto(
        table, fileIOManager, partitionSpecMapper, policiesMapper, tableTypeMapper);
  }

  protected Table createTable(
      TableIdentifier tableIdentifier,
      Schema writeSchema,
      PartitionSpec partitionSpec,
      String tableLocation,
      Map<String, String> tableProps,
      SortOrder sortOrder) {
    return catalog
        .buildTable(tableIdentifier, writeSchema)
        .withPartitionSpec(partitionSpec)
        .withLocation(tableLocation)
        .withProperties(tableProps)
        .withSortOrder(sortOrder)
        .create();
  }

  protected Table replaceTable(
      TableIdentifier tableIdentifier,
      Schema writeSchema,
      PartitionSpec partitionSpec,
      String tableLocation,
      Map<String, String> tableProps,
      SortOrder sortOrder) {
    BaseTransaction txn =
        (BaseTransaction)
            catalog
                .buildTable(tableIdentifier, writeSchema)
                .withPartitionSpec(partitionSpec)
                .withLocation(tableLocation)
                .withProperties(tableProps)
                .withSortOrder(sortOrder)
                .replaceTransaction();
    txn.commitTransaction();
    // The transaction's table would refresh metadata from HTS on access, returning stale metadata.
    // Instead, use underlyingOps which has refresh disabled after commit and still holds the
    // newly committed metadata.
    TableOperations ops = txn.underlyingOps();
    String fullname = "openhouse." + tableIdentifier.namespace() + "." + tableIdentifier.name();
    return new BaseTable(ops, fullname);
  }

  private boolean doUpdateSortOrderIfNeeded(
      UpdateProperties updateProperties,
      TableDto providedTableDto,
      Table existingTable,
      Schema writeSchema) {
    SortOrder sortOrder = getIcebergSortOrder(providedTableDto, writeSchema);
    if (sortOrder.equals(existingTable.sortOrder())) {
      return false;
    }
    updateProperties.set(SORT_ORDER_KEY, SortOrderParser.toJson(sortOrder));
    return true;
  }

  private SortOrder getIcebergSortOrder(TableDto tableDto, Schema writeSchema) {
    return tableDto.getSortOrder() == null
        ? SortOrder.unsorted()
        : SortOrderParser.fromJson(writeSchema, tableDto.getSortOrder());
  }

  private boolean skipEligibilityCheck(
      Map<String, String> existingTableProps, Map<String, String> newTableProps) {
    // If on the same cluster, table update is primary -> primary and must check all keys, so don't
    // skip validation
    if (existingTableProps
        .get(getCanonicalFieldName(CLUSTER_ID))
        .equals(newTableProps.get(getCanonicalFieldName(CLUSTER_ID)))) {
      return false;
    }

    // If the table is explicitly marked as replicated, skip eligibility check
    if (Boolean.parseBoolean(
        existingTableProps.getOrDefault(OPENHOUSE_IS_TABLE_REPLICATED_KEY, "false"))) {
      return true;
    }

    // For backwards compatibility check table types for a primary -> replica update
    TableType existingTableType =
        TableType.valueOf(existingTableProps.get(getCanonicalFieldName(TABLE_TYPE_KEY)));
    TableType newTableType =
        TableType.valueOf(newTableProps.get(getCanonicalFieldName(TABLE_TYPE_KEY)));

    // Legacy check to skip eligibility check for a primary -> replica update
    return existingTableType == TableType.REPLICA_TABLE && newTableType == TableType.PRIMARY_TABLE;
  }

  /**
   * Check the eligibility of table creation. Throw exceptions when invalidate behaviors detected
   * for {@link com.linkedin.openhouse.common.exception.handler.OpenHouseExceptionHandler} to deal
   * with.
   */
  protected void creationEligibilityCheck(TableDto tableDto) {
    versionCheck(null, tableDto);
    checkTableCountLimit(tableDto.getDatabaseId(), tableDto.getTableId());
  }

  @PostConstruct
  void registerTableCountLimitGauge() {
    if (clusterProperties.getMaxTablesPerDatabase() > 0) {
      meterRegistry.gauge(
          MetricsConstant.REPO_TABLE_COUNT_LIMIT,
          clusterProperties,
          ClusterProperties::getMaxTablesPerDatabase);
    }
  }

  /** Best-effort admission control: concurrent creates may exceed the ceiling. */
  private void checkTableCountLimit(String databaseId, String tableId) {
    long limit = clusterProperties.getMaxTablesPerDatabase();
    if (limit <= 0) {
      return;
    }
    // Reuse the paginated HTS total: one row plus a database-side count, not a table scan in Java.
    // Only persisted live TABLE rows count; views, soft-deleted rows and uncommitted stages do not.
    long tableCount =
        catalog.listTables(Namespace.of(databaseId), PageRequest.of(0, 1)).getTotalElements();
    databaseTableCounts.put(databaseId, tableCount);
    // Registers this database's gauge once; later calls return the existing gauge.
    Gauge.builder(
            MetricsConstant.REPO_TABLE_COUNT_DB_TOTAL_COUNT,
            () -> databaseTableCounts.get(databaseId))
        .tag(MetricsConstant.DATABASE_TAG, databaseId)
        .register(meterRegistry);
    if (tableCount < limit) {
      return;
    }
    if (tableFeatureToggle.isFeatureActivated(databaseId, tableId, BYPASS_TABLE_COUNT_LIMIT)) {
      meterRegistry
          .counter(
              MetricsConstant.REPO_TABLE_COUNT_LIMIT_BYPASSED_CTR,
              MetricsConstant.DATABASE_TAG,
              databaseId)
          .increment();
      return;
    }
    meterRegistry
        .counter(
            MetricsConstant.REPO_TABLE_COUNT_LIMIT_REJECTED_CTR,
            MetricsConstant.DATABASE_TAG,
            databaseId)
        .increment();
    throw new TableCountLimitExceededException(
        String.format(
            "Database %s has %d live tables, reaching the configured limit of %d. "
                + "Drop unused tables or contact the table owners before creating or restoring another table.",
            databaseId, tableCount, limit));
  }

  /**
   * RTAS is only permitted when the {@value CatalogConstants#RTAS_ENABLED_TABLE_PROP} table
   * property is set and neither WAP nor replication is enabled. Partition source columns must be
   * retained unless the existing table explicitly enables dropping them.
   *
   * @param tableIdentifier identifier for the table
   * @param writeSchema replacement schema
   */
  protected void validateReplaceTable(TableIdentifier tableIdentifier, Schema writeSchema) {
    // A replace is only permitted when RTAS is enabled on the table.
    Table table = catalog.loadTable(tableIdentifier);
    Map<String, String> existingProperties = table.properties();
    if (!Boolean.parseBoolean(existingProperties.get(RTAS_ENABLED_TABLE_PROP))) {
      throw new UnsupportedClientOperationException(
          UnsupportedClientOperationException.Operation.RTAS_DISABLED,
          String.format(
              "REPLACE TABLE AS SELECT is not enabled for table openhouse.%s.%s. You can enable this feature with 'ALTER TABLE openhouse.%s.%s SET TBLPROPERTIES ('%s'='true')'",
              tableIdentifier.namespace(),
              tableIdentifier.name(),
              tableIdentifier.namespace(),
              tableIdentifier.name(),
              RTAS_ENABLED_TABLE_PROP));
    }

    // RTAS is incompatible with WAP or replication.
    boolean wapEnabled = Boolean.parseBoolean(existingProperties.get(WAP_ENABLED_TABLE_PROP));
    Policies existingPolicies =
        policiesMapper.toPoliciesObject(existingProperties.get(POLICIES_KEY));
    boolean replicationEnabled =
        existingPolicies != null
            && existingPolicies.getReplication() != null
            && existingPolicies.getReplication().getConfig() != null
            && !existingPolicies.getReplication().getConfig().isEmpty();
    if (wapEnabled || replicationEnabled) {
      List<String> conflictingFeatures = new ArrayList<>();
      if (wapEnabled) {
        conflictingFeatures.add(String.format("WAP ('%s=true')", WAP_ENABLED_TABLE_PROP));
      }
      if (replicationEnabled) {
        conflictingFeatures.add("replication");
      }
      throw new UnsupportedClientOperationException(
          UnsupportedClientOperationException.Operation.RTAS_DISABLED,
          String.format(
              "REPLACE TABLE AS SELECT cannot be performed on table %s.%s while %s is enabled.",
              tableIdentifier.namespace(),
              tableIdentifier.name(),
              String.join(" and ", conflictingFeatures)));
    }

    if (!Boolean.parseBoolean(
        existingProperties.get(RTAS_PARTITION_COLUMN_DROP_ENABLED_TABLE_PROP))) {
      validatePartitionColumnsForReplace(table, writeSchema);
    }
  }

  private void validatePartitionColumnsForReplace(Table table, Schema writeSchema) {
    // Historical specs still reference their source columns after partitioning is removed.
    Set<Integer> partitionSourceIds =
        table.specs().values().stream()
            .flatMap(spec -> spec.fields().stream())
            .map(PartitionField::sourceId)
            .collect(Collectors.toSet());

    // RTAS request field IDs may be reassigned, so compare existing column paths by name.
    table.schema().idToName().entrySet().stream()
        .filter(column -> partitionSourceIds.contains(column.getKey()))
        .map(Map.Entry::getValue)
        .filter(columnName -> writeSchema.findField(columnName) == null)
        .sorted()
        .findFirst()
        .ifPresent(
            columnName -> {
              throw new HistoricPartitionColumnRemovedException(columnName);
            });
  }

  /**
   * Returns a copy of {@code requested} whose policies are the existing table's policies merged
   * with the request's. Policies are table metadata that a CREATE OR REPLACE must not silently
   * drop: each plane the request provides wins, and every plane it omits is carried forward from
   * the existing table.
   */
  private TableDto mergePoliciesFromExistingTable(
      TableIdentifier tableIdentifier, TableDto requested) {
    Policies existingPolicies =
        policiesMapper.toPoliciesObject(
            catalog.loadTable(tableIdentifier).properties().get(POLICIES_KEY));
    return requested
        .toBuilder()
        .policies(mergePolicies(existingPolicies, requested.getPolicies()))
        .build();
  }

  /**
   * A replace carries the existing table's retention policy over to the new schema, which can leave
   * the policy pointing at a column that the new schema no longer has, or at a granularity that no
   * longer matches the new time-partitioning. Reject such a replace upfront, at CREATE TABLE time,
   * instead of letting the write proceed and fail at commit time.
   *
   * @param tableDto table state to be persisted, with policies already merged and the new schema
   *     and time-partitioning applied
   */
  private void validateRetentionPolicyForReplace(TableDto tableDto) {
    Policies policies = tableDto.getPolicies();
    if (policies == null || policies.getRetention() == null) {
      return;
    }
    TableUri tableUri =
        TableUri.builder()
            .tableId(tableDto.getTableId())
            .databaseId(tableDto.getDatabaseId())
            .clusterId(tableDto.getClusterId())
            .build();
    retentionPolicySpecValidator
        .findViolation(
            policies.getRetention(), tableDto.getTimePartitioning(), tableDto.getSchema(), tableUri)
        .ifPresent(
            violation -> {
              throw new RequestValidationFailureException(
                  String.format(
                      "Replacing table %s is not allowed because its retention policy is incompatible with the new schema: %s. "
                          + "Update the retention policy with 'ALTER TABLE ... SET POLICY (RETENTION=...)' before replacing the table, "
                          + "or keep the columns the retention policy depends on in the new schema.",
                      tableUri, violation.getMessage()));
            });
  }

  /**
   * Per-plane merge of table policies for a replace. The builder is based on {@code existing}, so
   * any plane the request does not override is carried forward from the existing table.
   *
   * <ul>
   *   <li>{@code retention}, {@code replication}, {@code history}, {@code lockState}: the request
   *       wins when it provides the plane (non-null); otherwise the existing plane is kept.
   *   <li>{@code columnTags}: overwrite semantics -- a non-empty request map replaces the existing
   *       column tags wholesale; an absent or empty map keeps the existing tags. Clearing all tags
   *       cannot be expressed through a replace (use {@code ALTER TABLE ... MODIFY COLUMN ... UNSET
   *       TAG}).
   *   <li>{@code sharingEnabled}: a primitive boolean with no "unset" state, so it cannot be
   *       distinguished from a request that simply omits it. It is preserved from the existing
   *       table across a replace; change it with {@code ALTER TABLE ... SET POLICY (SHARING=...)}.
   * </ul>
   */
  static Policies mergePolicies(Policies existing, Policies requested) {
    if (existing == null) {
      return requested;
    }
    if (requested == null) {
      return existing;
    }
    return existing
        .toBuilder()
        .retention(
            requested.getRetention() != null ? requested.getRetention() : existing.getRetention())
        .columnTags(
            MapUtils.isEmpty(requested.getColumnTags())
                ? existing.getColumnTags()
                : requested.getColumnTags())
        .replication(
            requested.getReplication() != null
                ? requested.getReplication()
                : existing.getReplication())
        .history(requested.getHistory() != null ? requested.getHistory() : existing.getHistory())
        .lockState(
            requested.getLockState() != null ? requested.getLockState() : existing.getLockState())
        .build();
  }

  /**
   * Check the eligibility of table updates. Throw exceptions when invalidate behaviors detected for
   * {@link com.linkedin.openhouse.common.exception.handler.OpenHouseExceptionHandler} to deal with
   */
  @WithSpan("InternalRepository.updateEligibilityCheck")
  protected void updateEligibilityCheck(Table existingTable, TableDto tableDto) {
    if (!skipEligibilityCheck(existingTable.properties(), tableDto.getTableProperties())) {
      // eligibility check is relaxed for request from replication flow since preserved properties
      // & tableType will differ in tableDto and existing table.
      PartitionSpec partitionSpec = partitionSpecMapper.toPartitionSpec(tableDto);
      versionCheck(existingTable, tableDto);
      checkIfPreservedTblPropsModified(tableDto, existingTable);
      checkIfTableTypeModified(tableDto, existingTable);
      checkPartitionSpecEvolution(partitionSpec, existingTable.spec());
    }
  }

  /**
   * Ensure existing table's tableLocation (path to metadata.json) matches user provided baseVersion
   * (path to metadata.json of the table where the updates are based upon)
   */
  void versionCheck(Table existingTable, TableDto mergedTableDto) {
    String baseTableVersion = mergedTableDto.getTableVersion();

    if (existingTable != null) {
      String head = existingTable.properties().get(getCanonicalFieldName("tableLocation"));
      if (!getSchemeLessPath(baseTableVersion).equals(getSchemeLessPath(head))) {
        throw new CommitFailedException(
            String.format(
                "Conflict detected for databaseId: %s, tableId: %s, expected version: %s actual version %s: %s",
                mergedTableDto.getDatabaseId(),
                mergedTableDto.getTableId(),
                head,
                baseTableVersion,
                "The requested user table has been modified/created by other processes."));
      }
    } else {
      if (!ValidatorConstants.INITIAL_TABLE_VERSION.equals(baseTableVersion)) {
        throw new RequestValidationFailureException(
            String.format(
                "Request body contains incorrect version :%s, when request table doesn't exist and requested to be created. "
                    + "This might occur when updating a table that has been deleted already.",
                baseTableVersion));
      }
    }
  }

  /**
   * Validate that user is not attempting to add, alter or drop table properties under openhouse
   * namespace.
   *
   * @param tableDto Container of provided table metadata
   * @param table Container of existing table metadata
   */
  private void checkIfPreservedTblPropsModified(TableDto tableDto, Table table) {
    Map<String, String> existingTableProps = table == null ? Maps.newHashMap() : table.properties();
    Map<String, String> providedTableProps =
        tableDto.getTableProperties() == null ? Maps.newHashMap() : tableDto.getTableProperties();

    Map<String, String> extractedExistingProps =
        extractPreservedProps(existingTableProps, tableDto, preservedKeyChecker);
    Map<String, String> extractedProvidedProps =
        extractPreservedProps(providedTableProps, tableDto, preservedKeyChecker);
    if (!extractedExistingProps.equals(extractedProvidedProps)) {
      throw new UnsupportedClientOperationException(
          UnsupportedClientOperationException.Operation.ALTER_RESERVED_TBLPROPS,
          String.format(
              "Bad tblproperties provided: Can't add, alter or drop table properties due to the restriction: [%s], "
                  + "diff in existing & provided table properties: %s",
              preservedKeyChecker.describePreservedSpace(),
              (new GsonBuilder().setPrettyPrinting().create())
                  .toJson(Maps.difference(extractedExistingProps, extractedProvidedProps))));
    }
  }

  private void checkIfTableTypeModified(TableDto tableDto, Table table) {
    Map<String, String> existingTableProps = table == null ? Maps.newHashMap() : table.properties();
    if (existingTableProps.containsKey(getCanonicalFieldName(TABLE_TYPE_KEY))
        && !existingTableProps
            .get(getCanonicalFieldName(TABLE_TYPE_KEY))
            .equals(tableDto.getTableType().toString())) {
      throw new UnsupportedClientOperationException(
          UnsupportedClientOperationException.Operation.ALTER_TABLE_TYPE,
          String.format(
              "Bad tableType provided: Can't update tableType to [%s], "
                  + "existing table is of type [%s]",
              tableDto.getTableType(),
              existingTableProps.get(getCanonicalFieldName(TABLE_TYPE_KEY))));
    }
  }

  /**
   * computePropForNewTbl takes a tableDTO and returns a Map<String, String> representing {@link
   * Table} properties. policies from tableDTO is massaged into the properties map so that it can be
   * stored as part of properties in metadata.json
   *
   * @param tableDto
   * @return
   */
  @VisibleForTesting
  Map<String, String> computePropsForTableCreation(TableDto tableDto) {
    // Populate non-preserved keys, mainly user defined properties.
    Map<String, String> propertiesMap =
        tableDto.getTableProperties().entrySet().stream()
            .filter(
                entry ->
                    !preservedKeyChecker.isKeyPreservedForTable(entry.getKey(), tableDto)
                        || preservedKeyChecker.allowKeyInCreation(entry.getKey(), tableDto))
            .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));

    // Only set cluster default for DEFAULT_FILE_FORMAT if user hasn't provided a value
    // (which means either they didn't specify it, or the feature toggle filtered it out)
    if (!propertiesMap.containsKey(TableProperties.DEFAULT_FILE_FORMAT)) {
      propertiesMap.put(
          TableProperties.DEFAULT_FILE_FORMAT,
          clusterProperties.getClusterIcebergWriteFormatDefault());
    }

    // Only set cluster default for ORC_COMPRESSION if it is configured at the cluster level and the
    // user hasn't provided a value.
    String clusterOrcCompressionCodec =
        clusterProperties.getClusterIcebergWriteOrcCompressionCodec();
    if (clusterOrcCompressionCodec != null
        && !propertiesMap.containsKey(TableProperties.ORC_COMPRESSION)) {
      propertiesMap.put(TableProperties.ORC_COMPRESSION, clusterOrcCompressionCodec);
    }

    // Populate server reserved properties
    Map<String, String> dtoMap = tableDto.convertToMap();
    for (String htsFieldName : HTS_FIELD_NAMES) {
      if (dtoMap.get(htsFieldName) != null) {
        if (htsFieldName.equals("tableLocation")) {
          propertiesMap.put(
              getCanonicalFieldName(htsFieldName), getSchemeLessPath(dtoMap.get(htsFieldName)));
        } else {
          propertiesMap.put(getCanonicalFieldName(htsFieldName), dtoMap.get(htsFieldName));
        }
      }
    }

    // Populate policies
    String policiesString = policiesMapper.toPoliciesJsonString(tableDto);
    propertiesMap.put(InternalRepositoryUtils.POLICIES_KEY, policiesString);

    if (!CollectionUtils.isEmpty(tableDto.getJsonSnapshots())) {
      meterRegistry.counter(MetricsConstant.REPO_TABLE_CREATED_WITH_DATA_CTR).increment();
      propertiesMap.put(
          SNAPSHOTS_JSON_KEY, SnapshotsUtil.serializeList(tableDto.getJsonSnapshots()));
      if (!MapUtils.isEmpty(tableDto.getSnapshotRefs())) {
        propertiesMap.put(
            SNAPSHOTS_REFS_KEY, SnapshotsUtil.serializeMap(tableDto.getSnapshotRefs()));
      }
    }
    if (!CollectionUtils.isEmpty(tableDto.getNewIntermediateSchemas())) {
      propertiesMap.put(
          INTERMEDIATE_SCHEMAS_KEY,
          new GsonBuilder().create().toJson(tableDto.getNewIntermediateSchemas()));
    }
    if (tableDto.getTableType() != null) {
      propertiesMap.put(getCanonicalFieldName(TABLE_TYPE_KEY), tableDto.getTableType().toString());
    }

    // add a default property to indicate replicationState for table.
    // Required in addition to tableType to indicate if primary table is replicated or not
    propertiesMap.put(
        OPENHOUSE_IS_TABLE_REPLICATED_KEY,
        tableDto.getTableProperties() != null
            ? tableDto.getTableProperties().getOrDefault(OPENHOUSE_IS_TABLE_REPLICATED_KEY, "false")
            : "false");

    if (tableDto.isStageCreate()) {
      meterRegistry.counter(MetricsConstant.REPO_TABLE_CREATED_CTR_STAGED).increment();
      propertiesMap.put(IS_STAGE_CREATE_KEY, String.valueOf(tableDto.isStageCreate()));
    }

    if (tableDto.isStageReplace()) {
      meterRegistry.counter(MetricsConstant.REPO_TABLE_REPLACED_CTR_STAGED).increment();
      propertiesMap.put(IS_STAGE_REPLACE_KEY, String.valueOf(tableDto.isStageReplace()));
    }

    if (tableDto.isReplaceCommit()) {
      propertiesMap.put(CatalogConstants.IS_REPLACE_COMMIT_KEY, Boolean.TRUE.toString());
    }

    propertiesMap.put(
        TableProperties.METADATA_DELETE_AFTER_COMMIT_ENABLED,
        Boolean.toString(
            clusterProperties.isClusterIcebergWriteMetadataDeleteAfterCommitEnabled()));
    if (!propertiesMap.containsKey(TableProperties.METADATA_PREVIOUS_VERSIONS_MAX)) {
      propertiesMap.put(
          TableProperties.METADATA_PREVIOUS_VERSIONS_MAX,
          Integer.toString(clusterProperties.getClusterIcebergWriteMetadataPreviousVersionsMax()));
      log.info(
          "Setting the table property: {} to default value: {}.",
          TableProperties.METADATA_PREVIOUS_VERSIONS_MAX,
          Integer.toString(clusterProperties.getClusterIcebergWriteMetadataPreviousVersionsMax()));
    } else {
      log.info(
          "Using the value: {} for table property: {}.",
          propertiesMap.get(TableProperties.METADATA_PREVIOUS_VERSIONS_MAX),
          TableProperties.METADATA_PREVIOUS_VERSIONS_MAX);
    }
    propertiesMap.put(
        TableProperties.FORMAT_VERSION,
        Integer.toString(clusterProperties.getClusterIcebergFormatVersion()));

    return propertiesMap;
  }

  /**
   * Helper method to encapsulate the check for partitionSpec's evolution, mainly for readability of
   * main {@link #save(TableDto)} method.
   */
  private void checkPartitionSpecEvolution(PartitionSpec newSpec, PartitionSpec oldSpec) {
    if (!arePartitionColumnNamesSame(newSpec, oldSpec)) {
      meterRegistry
          .counter(MetricsConstant.REPO_TABLE_UNSUPPORTED_PARTITIONSPEC_EVOLUTION)
          .increment();
      throw new UnsupportedClientOperationException(
          UnsupportedClientOperationException.Operation.PARTITION_EVOLUTION,
          "Evolution of table partitioning and clustering columns are not supported, recreate the table with "
              + "new partition spec.");
    }
  }

  /** @return Whether there are any schema-updates actually materialized. */
  private boolean doUpdateSchemaIfNeeded(
      Schema writeSchema,
      Schema tableSchema,
      TableDto tableDto,
      UpdateProperties updateProperties) {
    // Normalize top-level column names in writeSchema to use the casing already present in
    // tableSchema (matched by Iceberg field ID). This enables case-insensitive writes: a writer
    // that submits "id" for a table column named "ID" will have its schema normalized to "ID"
    // before any comparison or storage, so the table's existing casing is never changed.
    // Tables where two columns share a case-folded name are excluded (ambiguous target column).
    if (!SchemaValidationUtil.hasDuplicateCaseInsensitiveColumnNames(tableSchema)) {
      writeSchema =
          BaseIcebergSchemaValidator.normalizeSchemaCasingToTable(writeSchema, tableSchema);
    }
    if (!writeSchema.sameSchema(tableSchema)) {
      try {
        schemaValidator.validateWriteSchema(tableSchema, writeSchema, tableDto.getTableUri());
        doSetNewIntermediateSchemasIfNeeded(updateProperties, tableDto);
        updateProperties.set(CatalogConstants.EVOLVED_SCHEMA_KEY, SchemaParser.toJson(writeSchema));
        return true;
      } catch (Exception e) {
        // TODO: Make upstream change to have explicit SchemaEvolutionFailureException
        // Currently(0.12.1) org.apache.iceberg.SchemaUpdate.updateColumn doesn't throw specific
        // exception.
        meterRegistry.counter(MetricsConstant.REPO_TABLE_INVALID_SCHEMA_EVOLUTION).increment();
        throw new InvalidSchemaEvolutionException(
            tableDto.getTableUri(), tableDto.getSchema(), tableSchema.toString(), e);
      }
    } else {
      return false;
    }
  }

  /**
   * @param updateProperties
   * @param providedTableDto
   * @return Whether there are any properties-updates actually materialized.
   */
  private boolean doUpdateUserPropsIfNeeded(
      UpdateProperties updateProperties, TableDto providedTableDto, Table existingTable) {
    // Only check user-defined props.
    Map<String, String> existingTableProps =
        getUserTblProps(existingTable.properties(), preservedKeyChecker, providedTableDto);
    Map<String, String> providedTableProps =
        providedTableDto.getTableProperties() == null
            ? null
            : getUserTblProps(
                providedTableDto.getTableProperties(), preservedKeyChecker, providedTableDto);

    return InternalRepositoryUtils.alterPropIfNeeded(
        updateProperties, existingTableProps, providedTableProps);
  }

  private boolean doUpdateSnapshotsIfNeeded(
      UpdateProperties updateProperties, TableDto providedTableDto) {
    if (CollectionUtils.isNotEmpty(providedTableDto.getJsonSnapshots())) {
      updateProperties.set(
          SNAPSHOTS_JSON_KEY, SnapshotsUtil.serializeList(providedTableDto.getJsonSnapshots()));
      if (MapUtils.isNotEmpty(providedTableDto.getSnapshotRefs())) {
        updateProperties.set(
            SNAPSHOTS_REFS_KEY, SnapshotsUtil.serializeMap(providedTableDto.getSnapshotRefs()));
      }
      return true;
    }
    return false;
  }

  /**
   * Whether {@code tableDto} syncs a replica table from its source on another cluster. Such a
   * commit's schemas are stored at their source schema-ids; see {@link ReplicaSchemaHistory}.
   */
  private boolean isReplicaSyncCommit(Table existingTable, TableDto tableDto) {
    String existingTableType =
        existingTable.properties().get(getCanonicalFieldName(TABLE_TYPE_KEY));
    return TableType.REPLICA_TABLE.toString().equals(existingTableType)
        && tableDto.getTableProperties() != null
        && skipEligibilityCheck(existingTable.properties(), tableDto.getTableProperties());
  }

  /**
   * Stores a replica commit's schemas, the new intermediate ones then {@code writeSchema}, at their
   * source schema-ids without schema evolution checks: the source validated them. Sets nothing when
   * the replica already has every schema and {@code writeSchema} is current.
   *
   * @return whether the replica's schemas change
   * @throws com.linkedin.openhouse.common.exception.CommitRejectedException if the schemas do not
   *     continue the replica's schema history
   */
  private boolean doSyncReplicaSchemasIfNeeded(
      Schema writeSchema, Table table, TableDto tableDto, UpdateProperties updateProperties) {
    List<Schema> sent =
        Stream.concat(
                Optional.ofNullable(tableDto.getNewIntermediateSchemas())
                    .orElseGet(Collections::emptyList).stream()
                    .map(SchemaParser::fromJson),
                Stream.of(writeSchema))
            .collect(Collectors.toList());
    String tableName = tableDto.getDatabaseId() + "." + tableDto.getTableId();
    List<Schema> newSchemas = ReplicaSchemaHistory.newSchemas(tableName, table.schemas(), sent);
    if (newSchemas.isEmpty() && writeSchema.schemaId() == table.schema().schemaId()) {
      return false;
    }
    updateProperties.set(
        REPLICA_SCHEMAS_KEY,
        new GsonBuilder()
            .create()
            .toJson(newSchemas.stream().map(SchemaParser::toJson).collect(Collectors.toList())));
    updateProperties.set(REPLICA_CURRENT_SCHEMA_ID_KEY, String.valueOf(writeSchema.schemaId()));
    log.info(
        "Adding {} schemas to replica table {}, current schema-id {}",
        newSchemas.size(),
        tableName,
        writeSchema.schemaId());
    return true;
  }

  /**
   * Sets intermediate schemas in table properties if they are provided in the TableDto.
   * Intermediate schemas are used during replication when multiple schema updates occur in a single
   * commit, allowing the full schema evolution history to be preserved.
   *
   * @param updateProperties The properties to update
   * @param tableDto The table DTO containing potential intermediate schemas
   */
  private void doSetNewIntermediateSchemasIfNeeded(
      UpdateProperties updateProperties, TableDto tableDto) {
    if (CollectionUtils.isNotEmpty(tableDto.getNewIntermediateSchemas())) {
      updateProperties.set(
          INTERMEDIATE_SCHEMAS_KEY,
          new GsonBuilder().create().toJson(tableDto.getNewIntermediateSchemas()));
      log.info(
          "Setting {} intermediate schemas for table {}.{}",
          tableDto.getNewIntermediateSchemas().size(),
          tableDto.getDatabaseId(),
          tableDto.getTableId());
    }
  }

  /**
   * check if an existing table has tableType set in table properties, if not the put operation
   * should add an explicit entry in tableProperties for openhouse.tableType = "PRIMARY_TABLE"
   */
  // TODO remove after all existing tables have been back-filled to have a tableType
  private boolean checkIfTableTypeAdded(
      UpdateProperties updateProperties, Map<String, String> existingTableProps) {
    boolean tableTypeAdded;
    if (existingTableProps.containsKey(getCanonicalFieldName(TABLE_TYPE_KEY))) {
      tableTypeAdded = false;
    } else {
      updateProperties.set(
          getCanonicalFieldName(TABLE_TYPE_KEY), TableType.PRIMARY_TABLE.toString());
      tableTypeAdded = true;
    }
    return tableTypeAdded;
  }

  private void overrideProperty(
      UpdateProperties updateProperties,
      String desiredFinalValue,
      String propertyKey,
      String overrideValue) {
    if (desiredFinalValue != null) {
      String desiredFinalValueForLog =
          desiredFinalValue.length() > 256
              ? desiredFinalValue.substring(0, 256) + "...(truncated)"
              : desiredFinalValue;
      log.info(
          "overrideProperty: stashing desiredFinalValue for {} into {}{} (desiredFinalValue={}), then overriding {} -> {}",
          propertyKey,
          CatalogConstants.TRANSIENT_RESTORE_PREFIX,
          propertyKey,
          desiredFinalValueForLog,
          propertyKey,
          overrideValue);
      updateProperties.set(
          CatalogConstants.TRANSIENT_RESTORE_PREFIX + propertyKey, desiredFinalValue);
    } else {
      log.info(
          "overrideProperty: desiredFinalValue is null for {}; setting {}{} as transient-added marker, then overriding {} -> {}",
          propertyKey,
          CatalogConstants.TRANSIENT_ADDED_PREFIX,
          propertyKey,
          propertyKey,
          overrideValue);
      updateProperties.set(CatalogConstants.TRANSIENT_ADDED_PREFIX + propertyKey, "");
    }
    updateProperties.set(propertyKey, overrideValue).commit();
  }

  @Timed(metricKey = MetricsConstant.REPO_TABLE_FIND_TIME)
  @Override
  public Optional<TableDto> findById(TableDtoPrimaryKey tableDtoPrimaryKey) {
    Table table;
    TableIdentifier tableId =
        TableIdentifier.of(tableDtoPrimaryKey.getDatabaseId(), tableDtoPrimaryKey.getTableId());
    try {
      table = catalog.loadTable(tableId);
    } catch (NoSuchTableException exception) {
      log.debug("User table does not exist:  " + tableId + " is required.");
      return Optional.empty();
    }
    return Optional.of(
        convertToTableDto(
            table, fileIOManager, partitionSpecMapper, policiesMapper, tableTypeMapper));
  }

  @Override
  public Optional<TableDto> findTableRefById(TableDtoPrimaryKey tableDtoPrimaryKey) {
    if (!(catalog instanceof OpenHouseInternalCatalog)) {
      throw new UnsupportedOperationException(
          "findTableRefById is not supported for catalog type: " + catalog.getClass().getName());
    }
    return ((OpenHouseInternalCatalog) catalog)
        .findHouseTable(
            TableIdentifier.of(tableDtoPrimaryKey.getDatabaseId(), tableDtoPrimaryKey.getTableId()))
        .map(
            houseTable ->
                TableDto.builder()
                    .databaseId(houseTable.getDatabaseId())
                    .tableId(houseTable.getTableId())
                    .tableUUID(houseTable.getTableUUID())
                    .tableLocation(houseTable.getTableLocation())
                    .build());
  }

  // FIXME: Likely need a cache layer to avoid expensive tableScan.
  @Timed(metricKey = MetricsConstant.REPO_TABLE_EXISTS_TIME)
  @Override
  public boolean existsById(TableDtoPrimaryKey tableDtoPrimaryKey) {
    return catalog.tableExists(
        TableIdentifier.of(tableDtoPrimaryKey.getDatabaseId(), tableDtoPrimaryKey.getTableId()));
  }

  @Timed(metricKey = MetricsConstant.REPO_TABLE_DELETE_TIME)
  @Override
  public void deleteById(TableDtoPrimaryKey tableDtoPrimaryKey) {
    catalog.dropTable(
        TableIdentifier.of(tableDtoPrimaryKey.getDatabaseId(), tableDtoPrimaryKey.getTableId()),
        true);
  }

  @Timed(metricKey = MetricsConstant.REPO_TABLE_DELETE_TIME)
  @Override
  public void deleteById(TableDtoPrimaryKey tableDtoPrimaryKey, String actingPrincipal) {
    catalog.dropTable(
        TableIdentifier.of(tableDtoPrimaryKey.getDatabaseId(), tableDtoPrimaryKey.getTableId()),
        true,
        actingPrincipal);
  }

  @Timed(metricKey = MetricsConstant.REPO_TABLES_SEARCH_BY_DATABASE_TIME)
  @Override
  public List<TableDto> searchTables(String databaseId) {
    return catalog.listTables(Namespace.of(databaseId)).stream()
        .map(tablesIdentifier -> mapper.toTableDto(tablesIdentifier))
        .collect(Collectors.toList());
  }

  @Timed(metricKey = MetricsConstant.REPO_TABLES_SEARCH_BY_DATABASE_PAGINATED_TIME)
  @Override
  public Page<TableDto> searchTables(String databaseId, Pageable pageable) {
    if (!(catalog instanceof OpenHouseInternalCatalog)) {
      throw new UnsupportedOperationException(
          "Does not support paginated search for getting all tables in a database");
    }
    return ((OpenHouseInternalCatalog) catalog)
        .listTables(Namespace.of(databaseId), pageable)
        .map(tablesIdentifier -> mapper.toTableDto(tablesIdentifier));
  }

  @Timed(metricKey = MetricsConstant.REPO_TABLES_SEARCH_BY_DATABASE_PAGINATED_TIME)
  @Override
  public Page<TableDto> searchTables(String databaseId, Pageable pageable, List<String> fields) {
    if (CollectionUtils.isEmpty(fields)) {
      return searchTables(databaseId, pageable);
    }
    if (!(catalog instanceof OpenHouseInternalCatalog)) {
      throw new UnsupportedOperationException(
          "Does not support paginated search for getting all tables in a database");
    }
    Set<String> fieldSet = new HashSet<>(fields);
    return ((OpenHouseInternalCatalog) catalog)
        .listHouseTables(Namespace.of(databaseId), pageable)
        .map(houseTable -> mapper.toTableDto(houseTable, fieldSet));
  }

  @Timed(metricKey = MetricsConstant.REPO_TABLE_IDS_FIND_ALL_TIME)
  @Override
  public List<TableDtoPrimaryKey> findAllIds() {
    return catalog.listTables(Namespace.empty()).stream()
        .map(key -> mapper.toTableDtoPrimaryKey(key))
        .collect(Collectors.toList());
  }

  @Timed(metricKey = MetricsConstant.REPO_TABLE_IDS_FIND_ALL_TIME)
  @Override
  public Page<TableDtoPrimaryKey> findAllIds(Pageable pageable) {
    if (!(catalog instanceof OpenHouseInternalCatalog)) {
      throw new UnsupportedOperationException(
          "Does not support paginated search for getting all databases");
    }
    return ((OpenHouseInternalCatalog) catalog)
        .listTables(Namespace.empty(), pageable)
        .map(key -> mapper.toTableDtoPrimaryKey(key));
  }

  /* IMPLEMENT AS NEEDED */
  @Timed(metricKey = MetricsConstant.REPO_TABLES_FIND_ALL_TIME)
  @Override
  public Iterable<TableDto> findAll() {
    List<Table> tables =
        catalog.listTables(Namespace.empty()).stream()
            .map(tableIdentifier -> catalog.loadTable(tableIdentifier))
            .collect(Collectors.toList());
    return tables.stream()
        .map(
            table ->
                convertToTableDto(
                    table, fileIOManager, partitionSpecMapper, policiesMapper, tableTypeMapper))
        .collect(Collectors.toList());
  }

  @Override
  public Iterable<TableDto> findAllById(Iterable<TableDtoPrimaryKey> tablePrimaryKeys) {
    throw getUnsupportedException();
  }

  @Override
  public <S extends TableDto> Iterable<S> saveAll(Iterable<S> entities) {
    throw getUnsupportedException();
  }

  @Override
  public long count() {
    throw getUnsupportedException();
  }

  @Timed(metricKey = MetricsConstant.REPO_TABLE_DELETE_TIME)
  @Override
  public void delete(TableDto entity) {
    /** Temporarily implemented for testing purposes. Need further work before productionization. */
    catalog.dropTable(TableIdentifier.of(entity.getDatabaseId(), entity.getTableId()));
  }

  @Override
  public void deleteAllById(Iterable<? extends TableDtoPrimaryKey> tablePrimaryKeys) {
    throw getUnsupportedException();
  }

  @Override
  public void deleteAll(Iterable<? extends TableDto> entities) {
    throw getUnsupportedException();
  }

  @Override
  public void deleteAll() {
    throw getUnsupportedException();
  }

  @Override
  public Iterable<TableDto> findAll(Sort sort) {
    throw getUnsupportedException();
  }

  @Override
  public Page<TableDto> findAll(Pageable pageable) {
    throw getUnsupportedException();
  }

  @Timed(metricKey = MetricsConstant.REPO_TABLE_RENAME_TIME)
  @Override
  public void rename(TableDtoPrimaryKey from, TableDtoPrimaryKey to) {
    catalog.renameTable(
        TableIdentifier.of(from.getDatabaseId(), from.getTableId()),
        TableIdentifier.of(to.getDatabaseId(), to.getTableId()));
  }

  @Timed(metricKey = MetricsConstant.REPO_TABLE_SEARCH_SOFT_DELETED_TIME)
  @Override
  public Page<SoftDeletedTableDto> searchSoftDeletedTables(
      String databaseId, String tableId, Pageable pageable) {
    if (catalog instanceof OpenHouseInternalCatalog) {
      return ((OpenHouseInternalCatalog) catalog)
          .searchSoftDeletedTables(Namespace.of(databaseId), tableId, pageable);
    } else {
      throw new UnsupportedOperationException(
          "SearchSoftDeletedTables is not supported for this catalog type: "
              + catalog.getClass().getSimpleName());
    }
  }

  @Timed(metricKey = MetricsConstant.REPO_PURGE_SOFT_DELETED_TIME)
  @Override
  public void purgeSoftDeletedTableById(TableDtoPrimaryKey tableDtoPrimaryKey, long purgeAfterMs) {
    if (catalog instanceof OpenHouseInternalCatalog) {
      ((OpenHouseInternalCatalog) catalog)
          .purgeSoftDeletedTables(
              tableDtoPrimaryKey.getDatabaseId(), tableDtoPrimaryKey.getTableId(), purgeAfterMs);
    } else {
      throw new UnsupportedOperationException(
          "purgeSoftDeletedTableById is not supported for this catalog type: "
              + catalog.getClass().getName());
    }
  }

  @Timed(metricKey = MetricsConstant.REPO_RESTORE_TABLE_TIME)
  @Override
  public void restoreTable(SoftDeletedTablePrimaryKey softDeletedTablePrimaryKey) {
    checkTableCountLimit(
        softDeletedTablePrimaryKey.getDatabaseId(), softDeletedTablePrimaryKey.getTableId());
    if (catalog instanceof OpenHouseInternalCatalog) {
      ((OpenHouseInternalCatalog) catalog)
          .restoreTable(
              softDeletedTablePrimaryKey.getDatabaseId(),
              softDeletedTablePrimaryKey.getTableId(),
              softDeletedTablePrimaryKey.getDeletedAtMs());
    } else {
      throw new UnsupportedOperationException(
          "restoreTable is not supported for this catalog type: " + catalog.getClass().getName());
    }
  }

  private UnsupportedOperationException getUnsupportedException() {
    return new UnsupportedOperationException(
        "Only save, findById, existsById supported for OpenHouseCatalog");
  }

  private Boolean arePartitionColumnNamesSame(PartitionSpec before, PartitionSpec newSpec) {
    return Iterators.elementsEqual(
        before.fields().stream().map(PartitionField::name).iterator(),
        newSpec.fields().stream().map(PartitionField::name).iterator());
  }
}
