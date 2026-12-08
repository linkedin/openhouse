package com.linkedin.openhouse.internal.catalog;

import static com.linkedin.openhouse.internal.catalog.mapper.HouseTableSerdeUtils.getCanonicalFieldName;

import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import com.google.common.reflect.TypeToken;
import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.linkedin.openhouse.cluster.metrics.micrometer.MetricsReporter;
import com.linkedin.openhouse.cluster.storage.Storage;
import com.linkedin.openhouse.cluster.storage.StorageClient;
import com.linkedin.openhouse.cluster.storage.hdfs.HdfsStorageClient;
import com.linkedin.openhouse.cluster.storage.local.LocalStorageClient;
import com.linkedin.openhouse.common.exception.CommitRejectedException;
import com.linkedin.openhouse.common.exception.InvalidTableMetadataException;
import com.linkedin.openhouse.common.exception.MetadataRefreshFailureContext;
import com.linkedin.openhouse.common.exception.StorageDependencyUnavailableException;
import com.linkedin.openhouse.internal.catalog.cache.TableMetadataCache;
import com.linkedin.openhouse.internal.catalog.exception.InvalidIcebergSnapshotException;
import com.linkedin.openhouse.internal.catalog.fileio.FileIOManager;
import com.linkedin.openhouse.internal.catalog.mapper.HouseTableMapper;
import com.linkedin.openhouse.internal.catalog.model.HouseTable;
import com.linkedin.openhouse.internal.catalog.model.HouseTablePrimaryKey;
import com.linkedin.openhouse.internal.catalog.repository.HouseTableRepository;
import com.linkedin.openhouse.internal.catalog.repository.exception.HouseTableCallerException;
import com.linkedin.openhouse.internal.catalog.repository.exception.HouseTableConcurrentUpdateException;
import com.linkedin.openhouse.internal.catalog.repository.exception.HouseTableNotFoundException;
import com.linkedin.openhouse.internal.catalog.utils.MetadataUpdateUtils;
import io.opentelemetry.api.GlobalOpenTelemetry;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.context.Scope;
import io.opentelemetry.instrumentation.annotations.WithSpan;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Clock;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.BinaryOperator;
import java.util.stream.Collectors;
import lombok.extern.slf4j.Slf4j;
import org.apache.hadoop.fs.FileSystem;
import org.apache.iceberg.BaseMetastoreTableOperations;
import org.apache.iceberg.PartitionField;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SchemaParser;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotRef;
import org.apache.iceberg.SortDirection;
import org.apache.iceberg.SortField;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.SortOrderParser;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.BadRequestException;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.exceptions.CommitStateUnknownException;
import org.apache.iceberg.exceptions.NotFoundException;
import org.apache.iceberg.exceptions.RuntimeIOException;
import org.apache.iceberg.exceptions.ServiceUnavailableException;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.expressions.Term;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.relocated.com.google.common.base.Objects;

@Slf4j
public class OpenHouseInternalTableOperations extends BaseMetastoreTableOperations {

  HouseTableRepository houseTableRepository;

  FileIO fileIO;

  HouseTableMapper houseTableMapper;

  TableIdentifier tableIdentifier;

  MetricsReporter metricsReporter;

  FileIOManager fileIOManager;

  TableMetadataCache tableMetadataCache;

  PostCommitOperationRunner postCommitOperationRunner;

  PreCommitCheckRunner preCommitCheckRunner;

  /**
   * Backward-compatible constructor without a {@link PostCommitOperationRunner} or {@link
   * PreCommitCheckRunner}: post-commit operations are disabled and no pre-commit checks run (no
   * runners wired).
   */
  public OpenHouseInternalTableOperations(
      HouseTableRepository houseTableRepository,
      FileIO fileIO,
      HouseTableMapper houseTableMapper,
      TableIdentifier tableIdentifier,
      MetricsReporter metricsReporter,
      FileIOManager fileIOManager,
      TableMetadataCache tableMetadataCache) {
    this(
        houseTableRepository,
        fileIO,
        houseTableMapper,
        tableIdentifier,
        metricsReporter,
        fileIOManager,
        tableMetadataCache,
        null,
        null);
  }

  public OpenHouseInternalTableOperations(
      HouseTableRepository houseTableRepository,
      FileIO fileIO,
      HouseTableMapper houseTableMapper,
      TableIdentifier tableIdentifier,
      MetricsReporter metricsReporter,
      FileIOManager fileIOManager,
      TableMetadataCache tableMetadataCache,
      PostCommitOperationRunner postCommitOperationRunner,
      PreCommitCheckRunner preCommitCheckRunner) {
    this.houseTableRepository = houseTableRepository;
    this.fileIO = fileIO;
    this.houseTableMapper = houseTableMapper;
    this.tableIdentifier = tableIdentifier;
    this.metricsReporter = metricsReporter;
    this.fileIOManager = fileIOManager;
    this.tableMetadataCache = tableMetadataCache;
    this.postCommitOperationRunner = postCommitOperationRunner;
    this.preCommitCheckRunner = preCommitCheckRunner;
  }

  private static final Gson GSON = new Gson();

  private static final Cache<String, Integer> CACHE =
      CacheBuilder.newBuilder().expireAfterWrite(5, TimeUnit.MINUTES).maximumSize(1000).build();

  /** Upper bound, and value OpenHouse stamps, for {@link TableProperties#MAX_REF_AGE_MS}. */
  private static final long MAX_REF_AGE_MS_LIMIT = TimeUnit.DAYS.toMillis(7);

  @Override
  protected String tableName() {
    return this.tableIdentifier.toString();
  }

  @Override
  public FileIO io() {
    return this.fileIO;
  }

  @WithSpan("IcebergTableOps.doRefresh")
  @Override
  protected void doRefresh() {
    Optional<HouseTable> houseTable = Optional.empty();
    try {
      houseTable =
          houseTableRepository.findById(
              HouseTablePrimaryKey.builder()
                  .databaseId(tableIdentifier.namespace().toString())
                  .tableId(tableIdentifier.name())
                  .build());
    } catch (HouseTableNotFoundException ne) {
      // This path is only expected during table-creation, where refresh() before creation is not
      // avoidable.
      log.debug(
          "Currently there's no entry that exists in House table for the key {}.{}",
          tableIdentifier.namespace().toString(),
          tableIdentifier.name());
      metricsReporter.count(InternalCatalogMetricsConstant.NO_TABLE_WHEN_REFRESH);
    }
    if (!houseTable.isPresent() && currentMetadataLocation() != null) {
      throw new IllegalStateException(
          String.format(
              "Cannot find table %s after refresh, maybe another process deleted it", tableName()));
    }
    refreshMetadata(houseTable.map(HouseTable::getTableLocation).orElse(null));
  }

  /** A wrapper function to encapsulate timer logic for loading metadata. */
  @WithSpan("IcebergTableOps.refreshMetadata")
  protected void refreshMetadata(final String metadataLoc) {
    long startTime = System.currentTimeMillis();
    boolean needToReload = !Objects.equal(currentMetadataLocation(), metadataLoc);
    Runnable r =
        () ->
            super.refreshFromMetadataLocation(
                metadataLoc, null, 20, this::loadTableMetadataWithCache);
    try {
      if (needToReload) {
        metricsReporter.executeWithStats(
            r, InternalCatalogMetricsConstant.METADATA_RETRIEVAL_LATENCY, getCatalogMetricTags());
      } else {
        r.run();
      }
      log.info(
          "refreshMetadata from location {} succeeded, took {} ms",
          metadataLoc,
          System.currentTimeMillis() - startTime);
    } catch (Exception e) {
      log.error(
          "refreshMetadata from location {} failed after {} ms",
          metadataLoc,
          System.currentTimeMillis() - startTime);
      throw classifyMetadataRefreshFailure(e);
    }
  }

  /**
   * Classifies a failure encountered while reading a table's Iceberg metadata so the API returns an
   * specific exception while preserving HTTP 500 for corrupt stored metadata.
   *
   * <p>Classification is by exception TYPE (walking the cause chain), never by parsing exception
   * messages, so it stays stable across Iceberg/Hadoop versions and locales.
   *
   * <ul>
   *   <li>Original exception (500) — stored metadata corruption: a missing metadata/manifest file
   *       ({@link NotFoundException}/{@link FileNotFoundException} = dangling pointer), an Iceberg
   *       invariant violation ({@link ValidationException}), or malformed metadata surfaced by the
   *       Iceberg parser as an {@link IllegalArgumentException}/ {@link IllegalStateException}. The
   *       table is permanently corrupted (repair or drop it).
   *   <li>{@link StorageDependencyUnavailableException} (503) — a transient storage-dependency
   *       failure: any other I/O error (Iceberg {@link ServiceUnavailableException}/{@link
   *       RuntimeIOException}, a {@link UncheckedIOException}, or an {@link IOException} subtype
   *       such as socket timeout, connection failure, or NameNode standby). Retriable, not
   *       corruption.
   *   <li>{@link InvalidTableMetadataException} (500) — anything else: an unexpected/uncategorized
   *       failure, treated as an OpenHouse implementation defect.
   * </ul>
   */
  @com.google.common.annotations.VisibleForTesting
  RuntimeException classifyMetadataRefreshFailure(Throwable e) {
    final String databaseId = tableIdentifier.namespace().toString();
    final String tableId = tableIdentifier.name();

    // 500: the metadata/manifest file is genuinely missing (dangling pointer). Checked before the
    // generic I/O branch because FileNotFoundException is itself an IOException.
    if (hasCauseOfType(e, NotFoundException.class)
        || hasCauseOfType(e, FileNotFoundException.class)) {
      return rethrowMetadataFailure(e, "PERSISTENT_DANGLING_METADATA_POINTER");
    }
    // 500: Iceberg invariant violation (e.g. snapshot-log/timestamp ordering).
    if (hasCauseOfType(e, ValidationException.class)) {
      return rethrowMetadataFailure(e, "SEMANTIC_METADATA_CORRUPTION");
    }
    // 503: any other I/O failure is a transient storage-dependency problem. Timeout / connection /
    // NameNode standby all extend IOException; Iceberg wraps I/O as ServiceUnavailableException or
    // RuntimeIOException, and UncheckedIOException wraps an IOException.
    if (hasCauseOfType(e, ServiceUnavailableException.class)
        || hasCauseOfType(e, RuntimeIOException.class)
        || hasCauseOfType(e, UncheckedIOException.class)
        || hasCauseOfType(e, IOException.class)) {
      return logClassifiedFailure(
          databaseId,
          tableId,
          "TRANSIENT_STORAGE_DEPENDENCY_FAILURE (503)",
          new StorageDependencyUnavailableException(databaseId, tableId, rootCauseMessage(e), e),
          e);
    }
    // 500: the Iceberg parser rejects malformed/inconsistent metadata with an
    // IllegalArgumentException/IllegalStateException (e.g. a missing schema/spec id, or a name that
    // is not a valid metadata file). In this metadata-load path these are corruption.
    if (hasCauseOfType(e, IllegalArgumentException.class)
        || hasCauseOfType(e, IllegalStateException.class)) {
      return rethrowMetadataFailure(e, "MALFORMED_METADATA");
    }
    // 500: unexpected/uncategorized -> OpenHouse implementation defect.
    return logClassifiedFailure(
        databaseId,
        tableId,
        "OPENHOUSE_INTERNAL_FAILURE (500)",
        new InvalidTableMetadataException(databaseId, tableId, rootCauseMessage(e), e),
        e);
  }

  // Iceberg's refresh API cannot declare checked exceptions; preserve the original throwable.
  @lombok.SneakyThrows
  private RuntimeException rethrowMetadataFailure(Throwable failure, String category) {
    MetadataRefreshFailureContext.mark(failure);
    log.error(
        "Metadata refresh failure for table {} classified as {} (500)",
        tableIdentifier,
        category,
        failure);
    throw failure;
  }

  /**
   * Logs the classification decision together with the original exception (including its stack
   * trace) so operators can see exactly which underlying failure was mapped to which category.
   */
  private static RuntimeException logClassifiedFailure(
      String databaseId,
      String tableId,
      String category,
      RuntimeException classified,
      Throwable original) {
    log.error(
        "Classified metadata refresh failure for table {}.{} as [{}]; returning {}. Original exception:",
        databaseId,
        tableId,
        category,
        classified.getClass().getSimpleName(),
        original);
    return classified;
  }

  private static boolean hasCauseOfType(Throwable e, Class<? extends Throwable> type) {
    for (Throwable t = e; t != null; t = t.getCause()) {
      if (type.isInstance(t)) {
        return true;
      }
      if (t == t.getCause()) {
        break;
      }
    }
    return false;
  }

  private static String rootCauseMessage(Throwable e) {
    Throwable root = e;
    while (root.getCause() != null && root.getCause() != root) {
      root = root.getCause();
    }
    return root.getMessage() == null
        ? root.getClass().getSimpleName()
        : root.getClass().getSimpleName() + ": " + root.getMessage();
  }

  /**
   * File location for the root table metadata location. OpenHouse Service writes the table metadata
   * in the root table directory. The path has a random UUID which allows concurrent writes at the
   * same version to safe write their local uncommitted versions.
   *
   * <p>The directory layout for a given OH table directory looks like below.
   *
   * <p>The root ./table_directory holds all the Table Metadata JSON files and sub-directories /data
   * and /metadata. The metadata sub-directory ./table_directory/metadata holds all the Manifest
   * List Files and Manifest Files. Finally, the data sub-directory ./table_directory/data holds all
   * the Data Files.
   *
   * @param metadata {@link TableMetadata} for which the metadata file location needs to be derived.
   * @param newVersion new table version.
   * @return path to the root table metadata location.
   */
  private static String rootMetadataFileLocation(TableMetadata metadata, int newVersion) {
    String codecName =
        metadata.property(
            TableProperties.METADATA_COMPRESSION, TableProperties.METADATA_COMPRESSION_DEFAULT);
    return String.format(
        "%s/%s",
        metadata.location(),
        String.format(
            "%05d-%s%s",
            newVersion, UUID.randomUUID(), TableMetadataParser.getFileExtension(codecName)));
  }

  /**
   * {@link BaseMetastoreTableOperations#commit(TableMetadata, TableMetadata)} operation forces
   * doRefresh() after a doCommit() operation succeeds. This workflow is problematic for
   * isStageCreate=true or isStageReplace=true tables, for which metadata.json is created but not
   * persisted in hts.
   *
   * <p>We override the default behavior and disable forced refresh for newly committed staged
   * tables.
   */
  @Override
  public void commit(TableMetadata base, TableMetadata metadata) {
    boolean isStageCreate =
        Boolean.parseBoolean(metadata.properties().get(CatalogConstants.IS_STAGE_CREATE_KEY));
    boolean isStageReplace =
        Boolean.parseBoolean(metadata.properties().get(CatalogConstants.IS_STAGE_REPLACE_KEY));
    super.commit(base, metadata);
    if (isStageCreate || isStageReplace) {
      disableRefresh(); /* disable forced refresh */
    }
  }

  /**
   * An internal helper method to rebuild the {@link TableMetadata} object with a parsed schema.
   *
   * @param newMetadata The current table metadata
   * @param schemaJson The parsed schema object
   * @param reuseMetadata Whether to reuse existing metadata or build from empty
   * @return Table metadata builder with the new schema set as current
   */
  private TableMetadata.Builder rebuildTblMetaWithSchemaBuilder(
      TableMetadata newMetadata, String schemaJson, boolean reuseMetadata) {
    Schema writerSchema = SchemaParser.fromJson(schemaJson);

    if (reuseMetadata) {
      return TableMetadata.buildFrom(newMetadata)
          .setCurrentSchema(writerSchema, writerSchema.highestFieldId());
    } else {
      return TableMetadata.buildFromEmpty()
          .setLocation(newMetadata.location())
          .setCurrentSchema(writerSchema, newMetadata.lastColumnId())
          .addPartitionSpec(
              rebuildPartitionSpec(newMetadata.spec(), newMetadata.schema(), writerSchema))
          .addSortOrder(rebuildSortOrder(newMetadata.sortOrder(), writerSchema))
          .setProperties(newMetadata.properties());
    }
  }

  @WithSpan("IcebergTableOps.doCommit")
  @SuppressWarnings("checkstyle:MissingSwitchDefault")
  @Override
  protected void doCommit(TableMetadata base, TableMetadata metadata) {

    // Handle all schema-related processing (client schema, evolved schema, intermediate schemas)
    metadata = processSchemas(base, metadata);

    Map<String, String> properties = prepareCommit(base, metadata);

    int version = currentVersion() + 1;
    CommitStatus commitStatus = CommitStatus.FAILURE;
    Optional<TableMetadata> committedMetadata = Optional.empty();
    // Classify the commit for the post-commit path: CREATE when there is no prior metadata; else a
    // metadata-only update by default, upgraded to DATA_UPDATE below once the committed metadata is
    // built and shown to carry a new snapshot. A rename is detected later and overrides this (set
    // in
    // the rename branch below). Read in the finally block to tag post-commit ops.
    CommitType commitType = base == null ? CommitType.CREATE : CommitType.METADATA_UPDATE;

    /* This method adds no fs scheme, and it persists in HTS that way. */
    final String newMetadataLocation = rootMetadataFileLocation(metadata, version);

    HouseTable houseTable = HouseTable.builder().build();
    try {
      // Now that we have metadataLocation we stamp it in metadata property.
      properties.remove(CatalogConstants.IS_REPLACE_COMMIT_KEY);
      failIfRetryUpdate(properties);

      properties.put(
          getCanonicalFieldName("tableVersion"),
          properties.getOrDefault(
              getCanonicalFieldName("tableLocation"), CatalogConstants.INITIAL_VERSION));
      properties.put(getCanonicalFieldName("tableLocation"), newMetadataLocation);

      String currentTsString = String.valueOf(Instant.now(Clock.systemUTC()).toEpochMilli());
      if (isReplicatedTableCreate(properties)) {
        currentTsString =
            metadata.properties().getOrDefault(CatalogConstants.LAST_UPDATED_MS, currentTsString);
      }
      properties.put(getCanonicalFieldName("lastModifiedTime"), currentTsString);
      if (base == null) {
        properties.put(getCanonicalFieldName("creationTime"), currentTsString);
      }

      if (properties.containsKey(CatalogConstants.EVOLVED_SCHEMA_KEY)) {
        properties.remove(CatalogConstants.EVOLVED_SCHEMA_KEY);
      }

      if (properties.containsKey(CatalogConstants.INTERMEDIATE_SCHEMAS_KEY)) {
        properties.remove(CatalogConstants.INTERMEDIATE_SCHEMAS_KEY);
      }

      String serializedSnapshotsToPut = properties.remove(CatalogConstants.SNAPSHOTS_JSON_KEY);
      String serializedSnapshotRefs = properties.remove(CatalogConstants.SNAPSHOTS_REFS_KEY);
      boolean isStageCreate =
          Boolean.parseBoolean(properties.remove(CatalogConstants.IS_STAGE_CREATE_KEY));
      boolean isStageReplace =
          Boolean.parseBoolean(properties.remove(CatalogConstants.IS_STAGE_REPLACE_KEY));
      String sortOrderJson = properties.remove(CatalogConstants.SORT_ORDER_KEY);
      logPropertiesMap(properties);

      TableMetadata metadataToCommit = metadata.replaceProperties(properties);

      if (sortOrderJson != null) {
        SortOrder sortOrder = SortOrderParser.fromJson(metadataToCommit.schema(), sortOrderJson);
        metadataToCommit = metadataToCommit.replaceSortOrder(sortOrder);
      }

      if (serializedSnapshotsToPut != null) {
        List<Snapshot> snapshotsToPut =
            SnapshotsUtil.parseSnapshots(fileIO, serializedSnapshotsToPut);
        Map<String, SnapshotRef> snapshotRefs =
            serializedSnapshotRefs == null
                ? new HashMap<>()
                : SnapshotsUtil.parseSnapshotRefs(serializedSnapshotRefs);

        TableMetadata.Builder builder = TableMetadata.buildFrom(metadataToCommit);

        // 1. Identify which snapshots are new vs existing
        Set<Long> existingSnapshotIds =
            metadataToCommit.snapshots().stream()
                .map(Snapshot::snapshotId)
                .collect(Collectors.toSet());
        Set<Long> newSnapshotIds =
            snapshotsToPut.stream().map(Snapshot::snapshotId).collect(Collectors.toSet());

        // 2. Add new snapshots
        snapshotsToPut.stream()
            .filter(s -> !existingSnapshotIds.contains(s.snapshotId()))
            .forEach(builder::addSnapshot);

        // 3. Remove snapshots that are no longer present in the client payload
        List<Long> toRemove =
            existingSnapshotIds.stream()
                .filter(id -> !newSnapshotIds.contains(id))
                .collect(Collectors.toList());
        if (!toRemove.isEmpty()) {
          builder.removeSnapshots(toRemove);
        }

        // 4. Sync Refs: Remove refs not in payload, Set/Update refs from payload
        metadataToCommit.refs().keySet().stream()
            .filter(ref -> !snapshotRefs.containsKey(ref))
            .forEach(builder::removeRef);

        snapshotRefs.forEach(builder::setRef);

        metadataToCommit = builder.build();
      }

      final TableMetadata updatedMtDataRef = metadataToCommit;
      Tracer tracer = GlobalOpenTelemetry.getTracer("openhouse-tables");
      Span writeSpan = tracer.spanBuilder("IcebergTableOps.writeMetadata").startSpan();
      long metadataUpdateStartTime = System.currentTimeMillis();
      try (Scope ignored = writeSpan.makeCurrent()) {
        metricsReporter.executeWithStats(
            () ->
                TableMetadataParser.write(
                    updatedMtDataRef, io().newOutputFile(newMetadataLocation)),
            InternalCatalogMetricsConstant.METADATA_UPDATE_LATENCY,
            getCatalogMetricTags());
        tableMetadataCache.seed(newMetadataLocation, updatedMtDataRef);
        log.info(
            "updateMetadata to location {} succeeded, took {} ms",
            newMetadataLocation,
            System.currentTimeMillis() - metadataUpdateStartTime);
      } catch (Exception e) {
        writeSpan.recordException(e);
        writeSpan.setStatus(StatusCode.ERROR);
        log.error(
            "updateMetadata to location {} failed after {} ms",
            newMetadataLocation,
            System.currentTimeMillis() - metadataUpdateStartTime,
            e);
        throw e;
      } finally {
        writeSpan.end();
      }

      houseTable = houseTableMapper.toHouseTable(updatedMtDataRef, fileIO);
      if (base != null
          && (properties.containsKey(CatalogConstants.OPENHOUSE_TABLEID_KEY)
                  && !properties
                      .get(CatalogConstants.OPENHOUSE_TABLEID_KEY)
                      .equalsIgnoreCase(this.tableIdentifier.name())
              || properties.containsKey(CatalogConstants.OPENHOUSE_DATABASEID_KEY)
                  && !properties
                      .get(CatalogConstants.OPENHOUSE_DATABASEID_KEY)
                      .equalsIgnoreCase(this.tableIdentifier.namespace().toString()))) {
        commitType = CommitType.CATALOG_UPDATE;
        houseTableRepository.rename(
            this.tableIdentifier.namespace().toString(),
            this.tableIdentifier.name(),
            properties.get(CatalogConstants.OPENHOUSE_DATABASEID_KEY),
            properties.get(CatalogConstants.OPENHOUSE_TABLEID_KEY),
            newMetadataLocation);
      } else if (!isStageCreate && !isStageReplace) {
        Span htsSpan = tracer.spanBuilder("IcebergTableOps.saveHouseTable").startSpan();
        try (Scope ignored = htsSpan.makeCurrent()) {
          houseTableRepository.save(houseTable);
        } catch (Exception e) {
          htsSpan.recordException(e);
          htsSpan.setStatus(StatusCode.ERROR);
          throw e;
        } finally {
          htsSpan.end();
        }
      } else {
        /**
         * Refresh current metadata for staged tables from newly created metadata file and disable
         * "forced refresh" in {@link OpenHouseInternalTableOperations#commit(TableMetadata,
         * TableMetadata)}
         */
        refreshMetadata(newMetadataLocation);
      }
      if (isReplicatedTableCreate(properties)) {
        updateMetadataFieldForTable(metadata, newMetadataLocation);
      }
      // The committed metadata now carries any snapshots the client pushed. A plain update that
      // produced a new snapshot is a data commit; leave a rename/create as classified above.
      if (commitType == CommitType.METADATA_UPDATE && producedNewSnapshot(base, updatedMtDataRef)) {
        commitType = CommitType.DATA_UPDATE;
      }
      committedMetadata = Optional.of(updatedMtDataRef);
      commitStatus = CommitStatus.SUCCESS;
    } catch (IOException ioe) {
      commitStatus = checkCommitStatus(newMetadataLocation, metadata);
      // clean up the HTS entry
      try {
        houseTableRepository.delete(houseTable);
      } catch (HouseTableCallerException
          | HouseTableNotFoundException
          | HouseTableConcurrentUpdateException e) {
        log.warn(
            "Failed to delete house table during IOException cleanup for table: {}",
            tableIdentifier,
            e);
      }
      throw new CommitFailedException(ioe);
    } catch (InvalidIcebergSnapshotException | IllegalArgumentException e) {
      throw new BadRequestException(e, e.getMessage());
    } catch (ValidationException e) {
      // Stale snapshot errors are retryable - client should refresh and retry
      if (isStaleSnapshotError(e)) {
        throw new CommitFailedException(e);
      }
      throw new BadRequestException(e, e.getMessage());
    } catch (CommitFailedException e) {
      throw e;
    } catch (HouseTableCallerException
        | HouseTableNotFoundException
        | HouseTableConcurrentUpdateException e) {
      throw new CommitFailedException(e);
    } catch (Throwable persistFailure) {
      // Try to reconnect and determine the commit status for unknown exception
      log.error(
          "Encounter unexpected error while updating metadata.json for table:" + tableIdentifier,
          persistFailure);
      commitStatus = checkCommitStatus(newMetadataLocation, metadata);
      switch (commitStatus) {
        case SUCCESS:
          log.debug("Calling doCommit succeeded");
          break;
        case FAILURE:
          // logging error and exception-throwing co-existence is needed, given the exception
          // handler in
          // org.apache.iceberg.BaseMetastoreCatalog.BaseMetastoreCatalogTableBuilder.create swallow
          // the
          // nested exception information.
          log.error("Exception details:", persistFailure);
          throw new CommitFailedException(
              persistFailure,
              String.format(
                  "Persisting metadata file %s at version %s for table %s failed while persisting to house table",
                  newMetadataLocation, version, GSON.toJson(houseTable)));
        case UNKNOWN:
          throw new CommitStateUnknownException(persistFailure);
      }
    } finally {
      switch (commitStatus) {
        case FAILURE:
          metricsReporter.count(InternalCatalogMetricsConstant.COMMIT_FAILED_CTR);
          break;
        case UNKNOWN:
          metricsReporter.count(InternalCatalogMetricsConstant.COMMIT_STATE_UNKNOWN);
          break;
        case SUCCESS:
          runPostCommitOperations(committedMetadata, commitType);
          break;
        default:
          break; /*should never happen, kept to silence SpotBugs*/
      }
    }
  }

  /**
   * Checks a commit before anything is written, so a rejection reaches the caller as thrown, with
   * no commit status to recover: the stale-base check, then OpenHouse's table property rules, then
   * the {@link PreCommitCheck}s. The checks run after the stale-base check, so a snapshot commit
   * built on an older table version gets the retryable conflict instead, and see the properties the
   * commit leaves. A rejected commit still counts as a failed commit.
   *
   * @return {@code metadata}'s properties, with the repository's temporary overrides restored and
   *     the table property rules applied, in a new map
   */
  private Map<String, String> prepareCommit(TableMetadata base, TableMetadata metadata) {
    try {
      abortIfWriterBaseDivergedFromCatalog(base, metadata);
      Map<String, String> properties = new HashMap<>(metadata.properties());
      restoreOverriddenProperties(properties);
      enforcePropertyRules(base, properties);
      if (preCommitCheckRunner != null) {
        preCommitCheckRunner.checkAll(tableIdentifier, base, metadata, properties);
      }
      return properties;
    } catch (CommitFailedException | CommitRejectedException e) {
      metricsReporter.count(InternalCatalogMetricsConstant.COMMIT_FAILED_CTR);
      throw e;
    }
  }

  /**
   * Applies OpenHouse's table property rules to the properties a commit will persist. doCommit runs
   * it on every commit path (create, replace, update, snapshot put, replication and rename),
   * including paths that skip repository-level property checks. Each rule sees the value committed
   * on {@code base} and the value this commit leaves, and returns the value to persist or rejects
   * the commit with a {@link CommitRejectedException} naming the rule.
   *
   * <p>The rules are the max-ref-age limit ({@link #boundMaxRefAge}) and the temporary table rules
   * ({@link #enforceTemporaryTableRules}).
   *
   * <p>Runs after restoreOverriddenProperties, so rules see the values that will be persisted, and
   * before failIfRetryUpdate, so a rejected commit does not mark its base version as attempted.
   */
  private void enforcePropertyRules(TableMetadata base, Map<String, String> properties) {
    enforcePropertyRule(base, properties, TableProperties.MAX_REF_AGE_MS, this::boundMaxRefAge);
    enforceTemporaryTableRules(base, properties);
  }

  /**
   * Fixes a temporary table's expiration time when the table becomes temporary, and keeps it fixed
   * until the table stops being temporary. An expired table accepts commits like any other table
   * until it is deleted.
   *
   * <ul>
   *   <li>While the table stays temporary, the commit keeps the committed expiration time.
   *   <li>When the table stops being temporary, the expiration time is removed. The commit may echo
   *       the committed time.
   *   <li>When the table becomes temporary, a missing time becomes {@link
   *       TemporaryTableProperties#DEFAULT_LIFETIME} from now, and a supplied time must be in the
   *       strict format and at most {@link TemporaryTableProperties#MAX_LIFETIME} from now. A past
   *       time is kept, and the table expires at once.
   *   <li>An ordinary table cannot have an expiration time.
   * </ul>
   */
  private void enforceTemporaryTableRules(TableMetadata base, Map<String, String> properties) {
    Instant now = Instant.now();
    Map<String, String> committedProperties =
        base == null ? Collections.emptyMap() : base.properties();
    Optional<String> committedTime =
        Optional.ofNullable(
            committedProperties.get(CatalogConstants.OPENHOUSE_EXPIRATION_TIME_KEY));
    Optional<String> requestedTime =
        Optional.ofNullable(properties.get(CatalogConstants.OPENHOUSE_EXPIRATION_TIME_KEY));
    boolean requestsTemporary = TemporaryTableProperties.isTemporary(properties);

    if (TemporaryTableProperties.isTemporary(committedProperties)) {
      boolean keepsCommittedTime =
          requestedTime.equals(committedTime) || (!requestsTemporary && !requestedTime.isPresent());
      if (!keepsCommittedTime) {
        throw new CommitRejectedException(
            String.format(
                "Table property %s on temporary table %s cannot be changed or removed; it is %s.",
                CatalogConstants.OPENHOUSE_EXPIRATION_TIME_KEY,
                tableIdentifier,
                committedTime.orElse("absent")));
      }
      if (!requestsTemporary) {
        properties.remove(CatalogConstants.OPENHOUSE_EXPIRATION_TIME_KEY);
      }
      return;
    }
    if (!requestsTemporary) {
      if (requestedTime.isPresent()) {
        throw new CommitRejectedException(
            String.format(
                "Table property %s on table %s requires %s=true.",
                CatalogConstants.OPENHOUSE_EXPIRATION_TIME_KEY,
                tableIdentifier,
                CatalogConstants.OPENHOUSE_TEMPORARY_KEY));
      }
      return;
    }
    String expirationTime =
        requestedTime.orElseGet(
            () ->
                TemporaryTableProperties.formatExpirationTime(
                    now.truncatedTo(ChronoUnit.SECONDS)
                        .plus(TemporaryTableProperties.DEFAULT_LIFETIME)));
    Instant expiration =
        TemporaryTableProperties.parseExpirationTime(expirationTime)
            .orElseThrow(
                () ->
                    new CommitRejectedException(
                        String.format(
                            "Table property %s on table %s must be a UTC time in the form %s, but"
                                + " is %s.",
                            CatalogConstants.OPENHOUSE_EXPIRATION_TIME_KEY,
                            tableIdentifier,
                            TemporaryTableProperties.EXPIRATION_TIME_FORMAT,
                            expirationTime)));
    if (expiration.isAfter(now.plus(TemporaryTableProperties.MAX_LIFETIME))) {
      throw new CommitRejectedException(
          String.format(
              "Table property %s on table %s must be at most 7 days after the commit, but is %s.",
              CatalogConstants.OPENHOUSE_EXPIRATION_TIME_KEY, tableIdentifier, expirationTime));
    }
    properties.put(CatalogConstants.OPENHOUSE_EXPIRATION_TIME_KEY, expirationTime);
  }

  /**
   * Sets {@code key} to {@code rule.apply(committed, requested)}, where either argument is null
   * when the property is absent; a null result removes the key.
   */
  private static void enforcePropertyRule(
      TableMetadata base, Map<String, String> properties, String key, BinaryOperator<String> rule) {
    String committed = base == null ? null : base.properties().get(key);
    String persisted = rule.apply(committed, properties.get(key));
    if (persisted == null) {
      properties.remove(key);
    } else {
      properties.put(key, persisted);
    }
  }

  /**
   * Keeps {@link TableProperties#MAX_REF_AGE_MS} in (0, 7 days], so snapshot expiration drops
   * branches and tags whose head snapshot is older than that. A missing value becomes seven days. A
   * commit that sets an out-of-bound value is rejected; an out-of-bound value the table already
   * held becomes seven days instead of failing an unrelated commit.
   */
  private String boundMaxRefAge(String committed, String requested) {
    if (requested == null) {
      return String.valueOf(MAX_REF_AGE_MS_LIMIT);
    }
    if (isWithinMaxRefAgeLimit(requested)) {
      return requested;
    }
    if (!requested.equals(committed)) {
      throw new CommitRejectedException(
          String.format(
              "Table property %s on table %s must be a positive number of milliseconds no greater"
                  + " than %d (7 days).",
              TableProperties.MAX_REF_AGE_MS, tableIdentifier, MAX_REF_AGE_MS_LIMIT));
    }
    log.info(
        "Replacing out-of-bound {}={} with {} for table {}",
        TableProperties.MAX_REF_AGE_MS,
        requested,
        MAX_REF_AGE_MS_LIMIT,
        tableIdentifier);
    return String.valueOf(MAX_REF_AGE_MS_LIMIT);
  }

  private static boolean isWithinMaxRefAgeLimit(String maxRefAgeMs) {
    try {
      long value = Long.parseLong(maxRefAgeMs);
      return value > 0 && value <= MAX_REF_AGE_MS_LIMIT;
    } catch (NumberFormatException e) {
      return false;
    }
  }

  /**
   * Fires best-effort post-commit operations for a successful commit, gated by a server-side kill
   * switch. Never throws: the commit has already durably succeeded and post-commit work must not
   * affect its outcome.
   */
  /**
   * Whether this commit produced a new snapshot relative to {@code base} — i.e. it is a data commit
   * (append/overwrite/delete/replace) rather than a metadata-only commit (property/schema/policy
   * change, which leaves the current snapshot unchanged). A snapshot expiration also leaves the
   * current snapshot id unchanged and is therefore treated as metadata-only here.
   *
   * @param base the prior table metadata (non-null; the create case is handled by the caller)
   * @param metadata the metadata being committed
   */
  private static boolean producedNewSnapshot(TableMetadata base, TableMetadata metadata) {
    Snapshot current = metadata.currentSnapshot();
    if (current == null) {
      return false;
    }
    Snapshot baseCurrent = base.currentSnapshot();
    return baseCurrent == null || baseCurrent.snapshotId() != current.snapshotId();
  }

  private void runPostCommitOperations(
      Optional<TableMetadata> committedMetadata, CommitType commitType) {
    if (postCommitOperationRunner == null || !postCommitOperationRunner.isEnabled()) {
      return;
    }
    try {
      committedMetadata.ifPresent(
          metadata ->
              postCommitOperationRunner.runAll(
                  new PostCommitContext(
                      tableIdentifier,
                      metadata,
                      commitType,
                      metadata.properties().get(CatalogConstants.OPENHOUSE_UUID_KEY))));
    } catch (Exception e) {
      // Exception, not Throwable: an Error such as OOM must propagate rather than be swallowed.
      log.error(
          "Failed to dispatch post-commit operations for table {} (nonfatal)", tableIdentifier, e);
    }
  }

  /**
   * Build a new partition spec with new schema from original pspec. The new pspec has the same
   * partition fields as the original pspec with source ids from the new schema
   *
   * @param originalPspec
   * @param originalSchema
   * @param newSchema
   * @return new partition spec
   */
  static PartitionSpec rebuildPartitionSpec(
      PartitionSpec originalPspec, Schema originalSchema, Schema newSchema) {
    PartitionSpec.Builder builder = PartitionSpec.builderFor(newSchema);

    for (PartitionField field : originalPspec.fields()) {
      // get field name from original schema using source id of partition field
      // because Pspec appends _bucket and _trunc to field name for bucket and truncate fields
      String fieldName = originalSchema.findField(field.sourceId()).name();
      // Check if the partition field is present in new schema
      if (newSchema.findField(fieldName) == null) {
        throw new IllegalArgumentException(
            "Field " + fieldName + " does not exist in the new schema");
      }
      // build the pspec from transform string representation
      buildPspecFromTransform(builder, field, fieldName);
    }

    return builder.build();
  }

  static void buildPspecFromTransform(
      PartitionSpec.Builder builder, PartitionField field, String fieldName) {
    // Recreate the transform using the string representation
    String transformString = field.transform().toString();

    // Add the field to the new PartitionSpec based on the transform type
    if ("identity".equalsIgnoreCase(transformString)) {
      builder.identity(fieldName);
    } else if (transformString.startsWith("bucket[")) {
      // Extract bucket number from the string (e.g., bucket[16])
      int numBuckets =
          Integer.parseInt(
              transformString.substring(
                  transformString.indexOf('[') + 1, transformString.indexOf(']')));
      builder.bucket(fieldName, numBuckets);
    } else if (transformString.startsWith("truncate[")) {
      // Extract width from the string (e.g., truncate[10])
      int width =
          Integer.parseInt(
              transformString.substring(
                  transformString.indexOf('[') + 1, transformString.indexOf(']')));
      builder.truncate(fieldName, width);
    } else if ("year".equalsIgnoreCase(transformString)) {
      builder.year(fieldName);
    } else if ("month".equalsIgnoreCase(transformString)) {
      builder.month(fieldName);
    } else if ("day".equalsIgnoreCase(transformString)) {
      builder.day(fieldName);
    } else if ("hour".equalsIgnoreCase(transformString)) {
      builder.hour(fieldName);
    } else {
      throw new UnsupportedOperationException("Unsupported transform: " + transformString);
    }
  }

  /**
   * Build a new sort order with new schema from original sort order. The new sort order has the
   * same fields as the original sort order with source ids from the new schema
   *
   * @param originalSortOrder
   * @param newSchema
   * @return new SortOrder
   */
  static SortOrder rebuildSortOrder(SortOrder originalSortOrder, Schema newSchema) {
    SortOrder.Builder builder = SortOrder.builderFor(newSchema);

    for (SortField field : originalSortOrder.fields()) {
      // Find the field name in the original schema based on the sourceId
      String fieldName = originalSortOrder.schema().findField(field.sourceId()).name();
      // Check if the sortorder field is present in new schema
      if (newSchema.findField(fieldName) == null) {
        throw new IllegalArgumentException(
            "Field " + fieldName + " does not exist in the new schema");
      }
      // Create a new SortField with the updated sourceId and original direction and null order
      Term term = Expressions.ref(fieldName);

      // Apply sort direction and null ordering with the updated sourceId
      if (field.direction() == SortDirection.ASC) {
        builder.asc(term, field.nullOrder());
      } else {
        builder.desc(term, field.nullOrder());
      }
    }

    return builder.build();
  }

  /**
   * Catalog-level CAS. Aborts the commit if the writer's declared base ({@code COMMIT_KEY}) does
   * not match the catalog's current persisted base. Closes the BaseTransaction.applyUpdates
   * silent-rebase variant of the stale-base bug class, where {@code applyUpdates} re-stamps the
   * writer's original (non-null) {@code COMMIT_KEY} on top of a concurrently-advanced base.
   *
   * <p>Commits that leave {@code COMMIT_KEY} unset (wholesale replace / create — replaceTable,
   * stage-create, stage-replace) are authoritative over the snapshot set and are intentionally not
   * defended: there is no stale base to compare against.
   *
   * <p>Must run before failIfRetryUpdate, which strips COMMIT_KEY from the doCommit-local
   * properties copy.
   *
   * @throws CommitFailedException when writer and catalog disagree on the base — retriable by
   *     Iceberg's commit loop after the writer refreshes
   */
  private void abortIfWriterBaseDivergedFromCatalog(TableMetadata base, TableMetadata metadata) {
    if (base == null || base.metadataFileLocation() == null) {
      // No persisted catalog state to defend (initial CREATE, or mid-CREATE constructed
      // metadata before any metadata.json has been written).
      return;
    }
    if (!metadata.properties().containsKey(CatalogConstants.SNAPSHOTS_JSON_KEY)) {
      // Not a snapshot-bearing writer commit (e.g. rename, property-only update, internal
      // metadata-field write). These paths legitimately have no COMMIT_KEY because they don't
      // go through OpenHouseInternalRepositoryImpl.save:187, and they don't carry the
      // stale-snapshot-list payload that the subtractive merge would silently expire.
      return;
    }
    String actualBase = base.metadataFileLocation();
    String writerClaimedBase = metadata.properties().get(CatalogConstants.COMMIT_KEY);

    if (writerClaimedBase == null) {
      return;
    }

    if (CatalogConstants.INITIAL_VERSION.equals(writerClaimedBase)
        || !new org.apache.hadoop.fs.Path(writerClaimedBase)
            .toUri()
            .getPath()
            .equals(new org.apache.hadoop.fs.Path(actualBase).toUri().getPath())) {
      throw new CommitFailedException(
          "Cannot commit: writer's declared base [%s] does not match the catalog's current "
              + "base [%s] for table %s. A concurrent commit landed between the writer's "
              + "loadTable and commit. Refresh and retry.",
          writerClaimedBase, actualBase, tableIdentifier);
    }
  }

  /**
   * If this commit comes from Iceberg built-in retry in
   * org.apache.iceberg.PropertiesUpdate#commit() Then throw fatal {@link CommitFailedException} to
   * inform users.
   */
  private void failIfRetryUpdate(Map<String, String> properties) {
    if (properties.containsKey(CatalogConstants.COMMIT_KEY)) {
      String userProvidedTblVer = properties.get(CatalogConstants.COMMIT_KEY);

      // If the commit is ever seen in the past, that indicates this commit is a retry and should
      // abort
      if (CACHE.getIfPresent(userProvidedTblVer) != null) {
        throw new CommitFailedException(
            String.format(
                "The user provided table version [%s] for table [%s] is stale, please consider retry from application",
                userProvidedTblVer, tableIdentifier));
      } else {
        CACHE.put(userProvidedTblVer, 1);
      }

      properties.remove(CatalogConstants.COMMIT_KEY);
    } else {
      // This should never occur except table-creation. However, when table-creation hits
      // concurrency issue
      // it throw AlreadyExistsException and will not trigger retry.
      metricsReporter.count(InternalCatalogMetricsConstant.MISSING_COMMIT_KEY);
    }
  }

  /**
   * Checks if a ValidationException is due to a stale snapshot (sequence number conflict). This
   * happens during concurrent modifications and should be retryable (409), not a bad request (400).
   */
  private boolean isStaleSnapshotError(ValidationException e) {
    String msg = e.getMessage();
    return msg != null
        && msg.contains("Cannot add snapshot with sequence number")
        && msg.contains("older than last sequence number");
  }

  /**
   * Process all schema-related operations including client schema (for new tables), evolved schema
   * (for updates), and intermediate schemas (for replication scenarios). This consolidates all
   * schema handling logic into a single method.
   *
   * @param base The base table metadata (null for new tables)
   * @param metadata The current table metadata
   * @return Updated table metadata with all schema changes applied
   */
  private TableMetadata processSchemas(TableMetadata base, TableMetadata metadata) {
    boolean isNewTable = (base == null);
    String finalSchemaUpdate =
        isNewTable && metadata.properties().get(CatalogConstants.CLIENT_TABLE_SCHEMA) != null
            ? metadata.properties().get(CatalogConstants.CLIENT_TABLE_SCHEMA)
            : metadata.properties().get(CatalogConstants.EVOLVED_SCHEMA_KEY);
    // If there is no schema update, return the original metadata
    if (finalSchemaUpdate == null) {
      return metadata;
    }
    List<String> newSchemas = getIntermediateSchemasFromProps(metadata);
    newSchemas.add(finalSchemaUpdate);
    TableMetadata.Builder updatedMetadataBuilder;

    // Process intermediate schemas first if present
    updatedMetadataBuilder =
        rebuildTblMetaWithSchemaBuilder(metadata, newSchemas.get(0), !isNewTable);

    newSchemas.stream()
        .skip(1) // Skip the initialization schema
        .forEach(
            schemaJson -> {
              try {
                Schema schema = SchemaParser.fromJson(schemaJson);
                updatedMetadataBuilder.setCurrentSchema(schema, schema.highestFieldId());
              } catch (Exception e) {
                log.error(
                    "Failed to process schema: {} for table {}", schemaJson, tableIdentifier, e);
              }
            });

    return updatedMetadataBuilder.build();
  }

  /** Helper function to dump contents for map in debugging mode. */
  private void logPropertiesMap(Map<String, String> map) {
    log.debug(" === Printing the table properties within doCommit method === ");
    for (Map.Entry<String, String> entry : map.entrySet()) {
      log.debug(entry.getKey() + ":" + entry.getValue());
    }
  }

  /**
   * Restores table properties that were temporarily overridden by the repository layer. Properties
   * marked with {@code TRANSIENT_RESTORE_PREFIX} have their original values reinstated, while those
   * marked with {@code TRANSIENT_ADDED_PREFIX} are removed entirely.
   *
   * @param properties mutable map of table properties
   */
  private void restoreOverriddenProperties(Map<String, String> properties) {
    final String restorePrefix = CatalogConstants.TRANSIENT_RESTORE_PREFIX;
    final String addedPrefix = CatalogConstants.TRANSIENT_ADDED_PREFIX;

    Map<String, String> toRestore = new HashMap<>();
    Set<String> toRemove = new java.util.HashSet<>();

    for (String key : new java.util.ArrayList<>(properties.keySet())) {
      if (key.startsWith(restorePrefix)) {
        String propertyKey = key.substring(restorePrefix.length());
        toRestore.put(propertyKey, properties.get(key));
        properties.remove(key);
      } else if (key.startsWith(addedPrefix)) {
        String propertyKey = key.substring(addedPrefix.length());
        toRemove.add(propertyKey);
        properties.remove(key);
      }
    }

    log.info(
        "restoreOverriddenProperties: restoring {} properties, removing {} transient-added properties",
        toRestore.size(),
        toRemove.size());

    toRestore.forEach(
        (propertyKey, originalValue) -> {
          if (originalValue == null) {
            log.info(
                "restoreOverriddenProperties: removing property {} because originalValue is null",
                propertyKey);
            properties.remove(propertyKey);
          } else {
            String originalValueForLog =
                originalValue.length() > 256
                    ? originalValue.substring(0, 256) + "...(truncated)"
                    : originalValue;
            log.info(
                "restoreOverriddenProperties: restoring property {} to {}",
                propertyKey,
                originalValueForLog);
            properties.put(propertyKey, originalValue);
          }
        });

    toRemove.forEach(
        propertyKey -> {
          log.info(
              "restoreOverriddenProperties: removing transient-added property {}", propertyKey);
          properties.remove(propertyKey);
        });
  }

  /**
   * Returns consistent metric tags for catalog metadata operations. This ensures both
   * METADATA_UPDATE_LATENCY and METADATA_RETRIEVAL_LATENCY are always emitted with the same tag
   * dimensions.
   *
   * @return Array of tag key-value pairs for catalog metadata metrics
   */
  private String[] getCatalogMetricTags() {
    return new String[] {};
  }

  /**
   * Updates metadata field for staged tables by extracting updateTimeStamp from metadata.properties
   * and updating the metadata file. Should be used only for replicated table.
   *
   * @param metadata The table metadata containing properties
   */
  private void updateMetadataFieldForTable(TableMetadata metadata, String tableLocation)
      throws IOException {
    String updateTimeStamp = metadata.properties().get(CatalogConstants.LAST_UPDATED_MS);
    if (updateTimeStamp != null) {
      Storage storage = fileIOManager.getStorage(fileIO);
      // Support only for HDFS Storage and local storage clients
      if (storage != null
          && (storage.getClient() instanceof HdfsStorageClient
              || storage.getClient() instanceof LocalStorageClient)) {
        StorageClient<?> client = storage.getClient();
        FileSystem fs = (FileSystem) client.getNativeClient();
        if (tableLocation != null) {
          MetadataUpdateUtils.updateMetadataField(
              fs, tableLocation, CatalogConstants.LAST_UPDATED_MS, Long.valueOf(updateTimeStamp));
        }
      }
    }
  }

  /**
   * Check if the properties have field values indicating a replicated table create request
   *
   * @param properties
   * @return
   */
  private boolean isReplicatedTableCreate(Map<String, String> properties) {
    return Boolean.parseBoolean(
            properties.getOrDefault(CatalogConstants.OPENHOUSE_IS_TABLE_REPLICATED_KEY, "false"))
        && properties
            .getOrDefault(
                CatalogConstants.OPENHOUSE_TABLE_VERSION, CatalogConstants.INITIAL_VERSION)
            .equals(CatalogConstants.INITIAL_VERSION);
  }

  private List<String> getIntermediateSchemasFromProps(TableMetadata metadata) {
    String serializedNewIntermediateSchemas =
        metadata.properties().get(CatalogConstants.INTERMEDIATE_SCHEMAS_KEY);
    if (serializedNewIntermediateSchemas == null) {
      return new ArrayList<>();
    }
    return new GsonBuilder()
        .create()
        .fromJson(serializedNewIntermediateSchemas, new TypeToken<List<String>>() {}.getType());
  }

  private TableMetadata loadTableMetadataWithCache(String metadataLocation) {
    return tableMetadataCache.load(
        metadataLocation, () -> TableMetadataParser.read(io(), metadataLocation));
  }
}
