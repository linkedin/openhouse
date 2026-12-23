package com.linkedin.openhouse.internal.catalog.view;

import static com.linkedin.openhouse.internal.catalog.InternalCatalogMetricsConstant.VIEW_COMMIT_LATENCY;
import static com.linkedin.openhouse.internal.catalog.InternalCatalogMetricsConstant.VIEW_METADATA_RETRIEVAL_LATENCY;
import static com.linkedin.openhouse.internal.catalog.InternalCatalogMetricsConstant.VIEW_METADATA_UPDATE_LATENCY;
import static com.linkedin.openhouse.internal.catalog.mapper.HouseTableSerdeUtils.getCanonicalFieldName;
import static com.linkedin.openhouse.internal.catalog.view.ViewSystemProperties.isSystemProperty;

import com.linkedin.openhouse.cluster.metrics.micrometer.MetricsReporter;
import com.linkedin.openhouse.cluster.storage.StorageType;
import com.linkedin.openhouse.internal.catalog.CatalogConstants;
import com.linkedin.openhouse.internal.catalog.fileio.FileIOManager;
import com.linkedin.openhouse.internal.catalog.model.HouseTable;
import com.linkedin.openhouse.internal.catalog.repository.HouseTableRepository;
import com.linkedin.openhouse.internal.catalog.repository.exception.HouseTableConcurrentUpdateException;
import com.linkedin.openhouse.internal.catalog.repository.exception.HouseTableRepositoryStateUnknownException;
import com.linkedin.openhouse.internal.catalog.view.model.SqlViewRepresentationIntent;
import com.linkedin.openhouse.internal.catalog.view.model.ViewCommitIntent;
import com.linkedin.openhouse.internal.catalog.view.model.ViewCommitResult;
import com.linkedin.openhouse.internal.catalog.view.model.ViewPointer;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import lombok.AllArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.iceberg.Schema;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.exceptions.AlreadyExistsException;
import org.apache.iceberg.exceptions.BadRequestException;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.exceptions.CommitStateUnknownException;
import org.apache.iceberg.exceptions.NoSuchViewException;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.view.ImmutableSQLViewRepresentation;
import org.apache.iceberg.view.ImmutableViewVersion;
import org.apache.iceberg.view.SQLViewRepresentation;
import org.apache.iceberg.view.ViewMetadata;
import org.apache.iceberg.view.ViewProperties;
import org.apache.iceberg.view.ViewRepresentation;
import org.apache.iceberg.view.ViewVersion;

/**
 * Iceberg-1.5 implementation of {@link ViewCommitEngine}: build metadata, write the file, then one
 * House Table compare-and-swap, never retried.
 *
 * <p>Build pointer rows directly: FileIO-to-storage lookup is ambiguous for HDFS and LOCAL.
 */
@AllArgsConstructor
@Slf4j
public class ViewCommitEngineImpl implements ViewCommitEngine {

  private static final String OPERATION_SUMMARY_KEY = "operation";
  private static final String CREATE_OPERATION = "create";
  private static final String REPLACE_OPERATION = "replace";

  private static final String METADATA_FILE_EXTENSION = ".metadata.json";

  private final HouseTableRepository houseTableRepository;

  private final FileIOManager fileIOManager;

  private final ViewMetadataCodec viewMetadataCodec;

  private final StorageType storageType;

  private final MetricsReporter metricsReporter;

  @Override
  public ViewCommitResult commit(ViewCommitIntent intent)
      throws ViewSourceDialectMismatchException, ViewSystemPropertiesMismatchException {
    return metricsReporter.executeWithStats(() -> commitInternal(intent), VIEW_COMMIT_LATENCY);
  }

  private ViewCommitResult commitInternal(ViewCommitIntent intent)
      throws ViewSourceDialectMismatchException, ViewSystemPropertiesMismatchException {
    requireCreateFlag(intent);
    // Create rejects supplied system fields; updates must echo them unchanged.
    if (intent.getIsCreate()) {
      rejectServerOwnedProperties(intent);
    }
    rejectDuplicateDialects(intent);
    return intent.getIsCreate() ? create(intent) : replace(intent);
  }

  private void rejectServerOwnedProperties(ViewCommitIntent intent) {
    for (String key : getPropertiesOrEmpty(intent).keySet()) {
      if (isSystemProperty(key)) {
        throw new BadRequestException(
            "Property %s is owned by OpenHouse and cannot be set by a caller", key);
      }
    }
  }

  /** Validate before no-op detection so duplicate dialects cannot be accepted unchanged. */
  private void rejectDuplicateDialects(ViewCommitIntent intent) {
    if (intent.getRepresentations() == null) {
      return;
    }
    Set<String> dialects = new HashSet<>();
    for (SqlViewRepresentationIntent representation : intent.getRepresentations()) {
      String dialect = representation.getDialect();
      if (dialect != null && !dialects.add(dialect.toLowerCase(Locale.ROOT))) {
        throw new BadRequestException("Cannot add multiple queries for dialect %s", dialect);
      }
    }
  }

  private ViewCommitResult create(ViewCommitIntent intent) {
    requireCreateInput(intent, intent.getViewUuid(), "viewUuid");
    requireCreateInput(intent, intent.getViewLocation(), "viewLocation");
    requireCreateInput(intent, intent.getStorageType(), "storageType");
    requireCreateInput(intent, intent.getSourceDialect(), "sourceDialect");

    // The snapshot is advisory; only the conditional write prevents concurrent creates.
    HouseTable occupant = intent.getBaseRow();
    if (occupant != null) {
      requireRowTargetsIntent(intent, occupant);
      rejectOccupiedName(intent, occupant);
    }

    String viewUuid = intent.getViewUuid();
    String viewLocation = intent.getViewLocation();
    FileIO fileIO = fileIOManager.getFileIO(storageType.fromString(intent.getStorageType()));

    String newMetadataLocation = generateMetadataFileLocation(viewLocation, 1);
    String now = String.valueOf(nowMillis());

    Map<String, String> properties = new LinkedHashMap<>(getPropertiesOrEmpty(intent));
    properties.put(ViewSystemProperties.SOURCE_DIALECT, intent.getSourceDialect());
    properties.put(ViewProperties.REPLACE_DROP_DIALECT_ALLOWED, "false");
    properties.put(getCanonicalFieldName("tableUUID"), viewUuid);
    properties.put(getCanonicalFieldName("tableId"), intent.getViewId());
    properties.put(getCanonicalFieldName("databaseId"), intent.getDatabaseId());
    properties.put(getCanonicalFieldName("tableCreator"), intent.getCreator());
    properties.put(getCanonicalFieldName("tableVersion"), CatalogConstants.INITIAL_VERSION);
    properties.put(getCanonicalFieldName("tableLocation"), newMetadataLocation);
    properties.put(getCanonicalFieldName("creationTime"), now);
    properties.put(getCanonicalFieldName("lastModifiedTime"), now);

    ViewMetadata metadata =
        ViewMetadata.builder()
            .assignUUID(viewUuid)
            .setLocation(viewLocation)
            .setCurrentVersion(
                buildCandidateVersion(intent, 1, CREATE_OPERATION, Long.parseLong(now)),
                intent.getSchema())
            .setProperties(properties)
            .build();

    return writeThenPublish(metadata, fileIO, intent.getStorageType(), newMetadataLocation, true);
  }

  private static void requireCreateInput(ViewCommitIntent intent, String value, String field) {
    if (value == null || value.trim().isEmpty()) {
      throw new BadRequestException(
          "Cannot create view %s.%s: %s is required and is not supplied by this layer",
          intent.getDatabaseId(), intent.getViewId(), field);
    }
  }

  private static void requireCreateFlag(ViewCommitIntent intent) {
    if (intent.getIsCreate() == null) {
      throw new BadRequestException(
          "Cannot commit view %s.%s: isCreate is required",
          intent.getDatabaseId(), intent.getViewId());
    }
  }

  private static void requireRowTargetsIntent(ViewCommitIntent intent, HouseTable row) {
    if (isBlank(row.getDatabaseId())
        || isBlank(row.getTableId())
        || !row.getDatabaseId().equalsIgnoreCase(intent.getDatabaseId())
        || !row.getTableId().equalsIgnoreCase(intent.getViewId())) {
      throw new BadRequestException(
          "Captured row %s.%s does not name the requested view %s.%s",
          row.getDatabaseId(), row.getTableId(), intent.getDatabaseId(), intent.getViewId());
    }
  }

  /** Missing pointer or storage indicates corrupt HTS state, not an absent view. */
  private static void requireViewPointerAndStorage(ViewCommitIntent intent, HouseTable row) {
    if (isBlank(row.getTableLocation())) {
      throw new IllegalStateException(
          String.format(
              "Corrupt view row %s.%s: tableLocation is missing",
              intent.getDatabaseId(), intent.getViewId()));
    }
    if (isBlank(row.getStorageType())) {
      throw new IllegalStateException(
          String.format(
              "Corrupt view row %s.%s: storageType is missing",
              intent.getDatabaseId(), intent.getViewId()));
    }
  }

  private static boolean isBlank(String value) {
    return value == null || value.trim().isEmpty();
  }

  private void rejectOccupiedName(ViewCommitIntent intent, HouseTable occupant) {
    throw new AlreadyExistsException(
        "Cannot create view %s.%s: name is already occupied by an entity of type %s",
        intent.getDatabaseId(), intent.getViewId(), occupant.getEntityType());
  }

  private static boolean isView(String entityType) {
    return CatalogConstants.ENTITY_TYPE_VIEW.equals(entityType);
  }

  private static void requireSourceDialectMatches(ViewCommitIntent intent, ViewMetadata current)
      throws ViewSourceDialectMismatchException {
    String currentSourceDialect = current.properties().get(ViewSystemProperties.SOURCE_DIALECT);
    if (isBlank(currentSourceDialect)) {
      throw new IllegalStateException(
          String.format(
              "Corrupt view metadata %s.%s: sourceDialect is missing or blank",
              intent.getDatabaseId(), intent.getViewId()));
    }
    if (!currentSourceDialect.equals(intent.getSourceDialect())) {
      throw new ViewSourceDialectMismatchException(intent.getDatabaseId(), intent.getViewId());
    }
  }

  private ViewCommitResult replace(ViewCommitIntent intent)
      throws ViewSourceDialectMismatchException, ViewSystemPropertiesMismatchException {
    HouseTable row = intent.getBaseRow();
    if (row == null || !isView(row.getEntityType())) {
      throw new NoSuchViewException(
          "View does not exist: %s.%s", intent.getDatabaseId(), intent.getViewId());
    }
    requireRowTargetsIntent(intent, row);
    requireViewPointerAndStorage(intent, row);

    // Use the captured storage and path; never refresh to a newer base.
    String capturedBase = row.getTableLocation();
    FileIO fileIO = fileIOManager.getFileIO(storageType.fromString(row.getStorageType()));
    ViewMetadata current =
        metricsReporter.executeWithStats(
            () -> viewMetadataCodec.read(fileIO.newInputFile(capturedBase)),
            VIEW_METADATA_RETRIEVAL_LATENCY);
    requireSourceDialectMatches(intent, current);
    checkSystemPropertiesUnchanged(intent, current);

    Map<String, String> currentUserProperties = extractUserProperties(current.properties());
    Map<String, String> userProperties = extractUserProperties(getPropertiesOrEmpty(intent));

    if (isUnchanged(intent, current, userProperties, currentUserProperties)) {
      return ViewCommitResult.builder()
          .pointer(toViewPointer(row))
          .viewUuid(current.uuid())
          .viewCreator(
              current
                  .properties()
                  .getOrDefault(getCanonicalFieldName("tableCreator"), intent.getCreator()))
          .lastModifiedTime(readLongProperty(current, "lastModifiedTime"))
          .created(false)
          .metadataChanged(false)
          .build();
    }

    String newMetadataLocation =
        generateMetadataFileLocation(current.location(), current.history().size() + 1);
    String now = String.valueOf(advanceLastModified(readLongProperty(current, "lastModifiedTime")));

    Map<String, String> properties = new LinkedHashMap<>(userProperties);
    properties.put(ViewProperties.REPLACE_DROP_DIALECT_ALLOWED, "false");
    properties.put(getCanonicalFieldName("tableUUID"), current.uuid());
    properties.put(getCanonicalFieldName("tableId"), intent.getViewId());
    properties.put(getCanonicalFieldName("databaseId"), intent.getDatabaseId());
    properties.put(
        getCanonicalFieldName("tableCreator"),
        current
            .properties()
            .getOrDefault(getCanonicalFieldName("tableCreator"), intent.getCreator()));
    properties.put(getCanonicalFieldName("tableVersion"), capturedBase);
    properties.put(getCanonicalFieldName("tableLocation"), newMetadataLocation);
    properties.put(
        getCanonicalFieldName("creationTime"),
        current.properties().getOrDefault(getCanonicalFieldName("creationTime"), now));
    properties.put(getCanonicalFieldName("lastModifiedTime"), now);

    Set<String> removedUserProperties = new HashSet<>(currentUserProperties.keySet());
    removedUserProperties.removeAll(userProperties.keySet());

    // setProperties merges; explicitly remove user keys absent from the complete request.
    ViewMetadata metadata =
        ViewMetadata.buildFrom(current)
            .setCurrentVersion(
                buildCandidateVersion(
                    intent, current.currentVersionId() + 1, REPLACE_OPERATION, Long.parseLong(now)),
                intent.getSchema())
            .removeProperties(removedUserProperties)
            .setProperties(properties)
            .build();

    return writeThenPublish(metadata, fileIO, row.getStorageType(), newMetadataLocation, false);
  }

  private boolean isUnchanged(
      ViewCommitIntent intent,
      ViewMetadata current,
      Map<String, String> userProperties,
      Map<String, String> currentUserProperties) {
    ViewVersion version = current.currentVersion();
    // sameSchema, not asStruct: the struct ignores identifier-field ids.
    return current.schema().sameSchema(intent.getSchema())
        && buildSortedRepresentationKeys(version)
            .equals(buildSortedRepresentationKeys(intent.getRepresentations()))
        && Objects.equals(version.defaultCatalog(), intent.getDefaultCatalog())
        // Match the normalization used when building metadata.
        && Objects.equals(
            version.defaultNamespace(), normalizeNamespace(intent.getDefaultNamespace()))
        && userProperties.equals(currentUserProperties);
  }

  private ViewCommitResult writeThenPublish(
      ViewMetadata metadata,
      FileIO fileIO,
      String storageTypeValue,
      String newMetadataLocation,
      boolean isCreate) {
    long lastModifiedTime = readLongProperty(metadata, "lastModifiedTime");
    metricsReporter.executeWithStats(
        () -> viewMetadataCodec.write(metadata, fileIO.newOutputFile(newMetadataLocation)),
        VIEW_METADATA_UPDATE_LATENCY);

    HouseTable pointer = buildPointerRow(metadata, storageTypeValue);

    HouseTable saved;
    try {
      saved = houseTableRepository.saveView(pointer);
    } catch (HouseTableConcurrentUpdateException e) {
      if (isCreate) {
        throw new AlreadyExistsException(
            e, "View already exists: %s.%s", pointer.getDatabaseId(), pointer.getTableId());
      } else {
        throw new CommitFailedException(
            e,
            "Cannot replace view %s.%s: it was modified concurrently",
            pointer.getDatabaseId(),
            pointer.getTableId());
      }
    } catch (HouseTableRepositoryStateUnknownException e) {
      // Not retried, re-read or cleaned up: the write may have landed.
      throw new CommitStateUnknownException(e);
    }

    return ViewCommitResult.builder()
        .pointer(toViewPointer(saved))
        .viewUuid(metadata.uuid())
        .viewCreator(metadata.properties().get(getCanonicalFieldName("tableCreator")))
        .lastModifiedTime(lastModifiedTime)
        .created(isCreate)
        .metadataChanged(true)
        .build();
  }

  private static HouseTable buildPointerRow(ViewMetadata metadata, String storageTypeValue) {
    Map<String, String> properties = metadata.properties();
    return HouseTable.builder()
        .databaseId(properties.get(getCanonicalFieldName("databaseId")))
        .tableId(properties.get(getCanonicalFieldName("tableId")))
        .tableUUID(properties.get(getCanonicalFieldName("tableUUID")))
        .tableVersion(properties.get(getCanonicalFieldName("tableVersion")))
        .tableLocation(properties.get(getCanonicalFieldName("tableLocation")))
        .tableCreator(properties.get(getCanonicalFieldName("tableCreator")))
        .creationTime(readLongProperty(metadata, "creationTime"))
        .storageType(storageTypeValue)
        .build();
  }

  /** The version id is a placeholder that Iceberg reassigns. */
  private static ViewVersion buildCandidateVersion(
      ViewCommitIntent intent,
      int candidateVersionId,
      String operation,
      long candidateTimestampMillis) {
    List<ViewRepresentation> representations = new ArrayList<>();
    if (intent.getRepresentations() != null) {
      for (SqlViewRepresentationIntent representation : intent.getRepresentations()) {
        representations.add(
            ImmutableSQLViewRepresentation.builder()
                .sql(representation.getSql())
                .dialect(representation.getDialect())
                .build());
      }
    }

    ImmutableViewVersion.Builder builder =
        ImmutableViewVersion.builder()
            .versionId(candidateVersionId)
            .timestampMillis(candidateTimestampMillis)
            .schemaId(Optional.ofNullable(intent.getSchema()).map(Schema::schemaId).orElse(0))
            .defaultNamespace(normalizeNamespace(intent.getDefaultNamespace()))
            .putSummary(OPERATION_SUMMARY_KEY, operation)
            .addAllRepresentations(representations);
    if (intent.getDefaultCatalog() != null) {
      builder.defaultCatalog(intent.getDefaultCatalog());
    }
    return builder.build();
  }

  /** Embeds a random UUID so concurrent writers don't collide. */
  private static String generateMetadataFileLocation(String viewLocation, int version) {
    return String.format(
        "%s/%05d-%s%s", viewLocation, version, UUID.randomUUID(), METADATA_FILE_EXTENSION);
  }

  private static ViewPointer toViewPointer(HouseTable row) {
    return ViewPointer.builder()
        .databaseId(row.getDatabaseId())
        .viewId(row.getTableId())
        .metadataLocation(row.getTableLocation())
        .storageType(row.getStorageType())
        .creationTime(row.getCreationTime())
        .build();
  }

  private static Map<String, String> getPropertiesOrEmpty(ViewCommitIntent intent) {
    return intent.getViewProperties() == null ? Collections.emptyMap() : intent.getViewProperties();
  }

  private static void checkSystemPropertiesUnchanged(ViewCommitIntent intent, ViewMetadata current)
      throws ViewSystemPropertiesMismatchException {
    if (!systemProperties(current.properties())
        .equals(systemProperties(getPropertiesOrEmpty(intent)))) {
      throw new ViewSystemPropertiesMismatchException();
    }
  }

  private static Map<String, String> systemProperties(Map<String, String> properties)
      throws ViewSystemPropertiesMismatchException {
    Map<String, String> result = new LinkedHashMap<>();
    for (Map.Entry<String, String> entry : properties.entrySet()) {
      String key = entry.getKey();
      if (isSystemProperty(key)) {
        String normalized = key.toLowerCase(Locale.ROOT);
        if (result.containsKey(normalized)) {
          throw new ViewSystemPropertiesMismatchException();
        }
        result.put(normalized, entry.getValue());
      }
    }
    return result;
  }

  private static Map<String, String> extractUserProperties(Map<String, String> properties) {
    Map<String, String> userProperties = new LinkedHashMap<>();
    properties.forEach(
        (key, value) -> {
          if (!isSystemProperty(key)) {
            userProperties.put(key, value);
          }
        });
    return userProperties;
  }

  private static List<String> buildSortedRepresentationKeys(ViewVersion version) {
    List<String> pairs = new ArrayList<>();
    for (ViewRepresentation representation : version.representations()) {
      if (representation instanceof SQLViewRepresentation) {
        SQLViewRepresentation sql = (SQLViewRepresentation) representation;
        pairs.add(buildRepresentationKey(sql.dialect(), sql.sql()));
      }
    }
    Collections.sort(pairs);
    return pairs;
  }

  private static List<String> buildSortedRepresentationKeys(
      List<SqlViewRepresentationIntent> representations) {
    List<String> pairs = new ArrayList<>();
    if (representations != null) {
      for (SqlViewRepresentationIntent representation : representations) {
        pairs.add(buildRepresentationKey(representation.getDialect(), representation.getSql()));
      }
    }
    Collections.sort(pairs);
    return pairs;
  }

  private static String buildRepresentationKey(String dialect, String sql) {
    return dialect + '\u0000' + sql;
  }

  private static long readLongProperty(ViewMetadata metadata, String htsField) {
    String value = metadata.properties().get(getCanonicalFieldName(htsField));
    return value == null ? 0L : Long.parseLong(value);
  }

  private static Namespace normalizeNamespace(Namespace defaultNamespace) {
    return defaultNamespace == null ? Namespace.empty() : defaultNamespace;
  }

  /** Overridable for deterministic tests. */
  protected long nowMillis() {
    return Instant.now(Clock.systemUTC()).toEpochMilli();
  }

  /** Keep timestamps monotonic, saturating at Long.MAX_VALUE. */
  private long advanceLastModified(long previousLastModified) {
    long now = nowMillis();
    if (previousLastModified == Long.MAX_VALUE) {
      return Long.MAX_VALUE;
    }
    return Math.max(now, previousLastModified + 1);
  }
}
