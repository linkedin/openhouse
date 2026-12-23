package com.linkedin.openhouse.housetables.services;

import static com.linkedin.openhouse.common.utils.PageableUtil.createPageable;

import com.linkedin.openhouse.cluster.metrics.micrometer.MetricsReporter;
import com.linkedin.openhouse.common.exception.AlreadyExistsException;
import com.linkedin.openhouse.common.exception.EntityConcurrentModificationException;
import com.linkedin.openhouse.common.exception.NoSuchSoftDeletedUserTableException;
import com.linkedin.openhouse.common.exception.NoSuchUserTableException;
import com.linkedin.openhouse.common.exception.RequestValidationFailureException;
import com.linkedin.openhouse.common.metrics.MetricsConstant;
import com.linkedin.openhouse.housetables.api.spec.model.UserTable;
import com.linkedin.openhouse.housetables.dto.mapper.SoftDeletedUserTablesMapper;
import com.linkedin.openhouse.housetables.dto.mapper.UserTablesMapper;
import com.linkedin.openhouse.housetables.dto.model.UserTableDto;
import com.linkedin.openhouse.housetables.metrics.UserTableMetricsConstant;
import com.linkedin.openhouse.housetables.model.EntityType;
import com.linkedin.openhouse.housetables.model.SoftDeletedUserTableRow;
import com.linkedin.openhouse.housetables.model.SoftDeletedUserTableRowPrimaryKey;
import com.linkedin.openhouse.housetables.model.UserTableRow;
import com.linkedin.openhouse.housetables.model.UserTableRowPrimaryKey;
import com.linkedin.openhouse.housetables.repository.impl.jdbc.SoftDeletedUserTableHtsJdbcRepository;
import com.linkedin.openhouse.housetables.repository.impl.jdbc.UserTableHtsJdbcRepository;
import com.linkedin.openhouse.housetables.services.model.ExpiredTableCursor;
import com.linkedin.openhouse.housetables.services.model.ExpiredTablesPage;
import com.linkedin.openhouse.housetables.services.model.PurgeClaimResult;
import com.linkedin.openhouse.housetables.services.model.PurgeResult;
import com.linkedin.openhouse.housetables.services.model.UserViewQuery;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.stream.Collectors;
import java.util.stream.StreamSupport;
import lombok.extern.slf4j.Slf4j;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Pageable;
import org.springframework.data.domain.Sort;
import org.springframework.data.util.Pair;
import org.springframework.orm.ObjectOptimisticLockingFailureException;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

@Component
@Slf4j
public class UserTablesServiceImpl implements UserTablesService {

  @Autowired UserTableHtsJdbcRepository htsJdbcRepository;

  @Autowired UserTablesMapper userTablesMapper;

  @Autowired SoftDeletedUserTableHtsJdbcRepository softDeletedHtsJdbcRepository;

  @Autowired SoftDeletedUserTablesMapper softDeletedUserTablesMapper;

  /**
   * The expired list never uses a cutoff later than the HTS clock minus this margin. It must be
   * larger than the clock difference between HTS hosts. Default 1 hour.
   */
  @Value("${housetables.soft-delete.expired-list-safety-margin-ms:3600000}")
  long expiredListSafetyMarginMs;

  private static final MetricsReporter METRICS_REPORTER =
      MetricsReporter.of(MetricsConstant.HOUSETABLES_SERVICE);
  @Autowired private SoftDeletedUserTableHtsJdbcRepository softDeletedUserTableHtsJdbcRepository;

  @Override
  public UserTableDto getUserTable(String databaseId, String tableId) {
    UserTableRow userTableRow;

    try {
      userTableRow =
          htsJdbcRepository
              .findTableByDatabaseIdIgnoreCaseAndTableIdIgnoreCase(databaseId, tableId)
              .orElseThrow(NoSuchElementException::new);
    } catch (NoSuchElementException ne) {
      throw new NoSuchUserTableException(databaseId, tableId, ne);
    }

    return userTablesMapper.toUserTableDto(userTableRow);
  }

  @Override
  public Optional<UserTableDto> getNeutralEntity(String databaseId, String tableId) {
    return htsJdbcRepository
        .findByDatabaseIdIgnoreCaseAndTableIdIgnoreCase(databaseId, tableId)
        .map(userTablesMapper::toUserTableDto);
  }

  @Override
  public Optional<UserTableDto> getUserView(String databaseId, String tableId) {
    return htsJdbcRepository
        .findViewByDatabaseIdIgnoreCaseAndTableIdIgnoreCase(databaseId, tableId)
        .map(userTablesMapper::toUserTableDto);
  }

  @Override
  public Page<UserTableDto> getAllUserViews(
      UserViewQuery query, int page, int size, String sortBy) {
    METRICS_REPORTER.count(UserTableMetricsConstant.HTS_PAGE_VIEWS_REQUEST);
    Pageable pageable = createPageable(page, size, sortBy, "tableId");
    return METRICS_REPORTER.executeWithStats(
        () -> findViewRows(query, pageable).map(userTablesMapper::toUserTableDto),
        UserTableMetricsConstant.HTS_PAGE_VIEWS_TIME);
  }

  @Override
  public Pair<UserTableDto, Boolean> putUserView(UserTable userView) {
    if (userView.getExpectedMetadataLocation() != null) {
      throw new RequestValidationFailureException(
          "expectedMetadataLocation is only supported for table updates");
    }
    return persistTypedEntity(userView, EntityType.VIEW);
  }

  @Override
  public boolean deleteUserView(String databaseId, String tableId) {
    // Views cannot be soft-deleted by design.
    return htsJdbcRepository.deleteViewById(
            UserTableRowPrimaryKey.builder().databaseId(databaseId).tableId(tableId).build())
        != 0;
  }

  @Override
  public List<UserTableDto> getAllUserTables(UserTable userTable) {
    if (isListDatabases(userTable)) {
      return listDatabases();
    } else if (isListTables(userTable)) {
      return listTables(userTable);
    } else if (isListTablesWithPattern(userTable)) {
      return listTablesWithPattern(userTable);
    } else {
      return searchTables(userTable);
    }
  }

  @Override
  public Page<UserTableDto> getAllUserTables(
      UserTable userTable, int page, int size, String sortBy) {
    if (isListDatabases(userTable)) {
      return listDatabases(page, size, sortBy);
    } else if (isListTables(userTable)) {
      return listTables(userTable, page, size, sortBy);
    } else if (isListTablesWithPattern(userTable)) {
      return listTablesWithPattern(userTable, page, size, sortBy);
    } else {
      return searchTables(userTable, page, size, sortBy);
    }
  }

  @Override
  public Pair<UserTableDto, Boolean> putUserTable(UserTable userTable) {
    if (userTable.getExpectedMetadataLocation() != null) {
      if (userTable.getTableVersion() != null) {
        throw new RequestValidationFailureException(
            "Supply expectedMetadataLocation or tableVersion, not both");
      }
      Optional<UserTableRow> current =
          htsJdbcRepository.findTableByDatabaseIdIgnoreCaseAndTableIdIgnoreCase(
              userTable.getDatabaseId(), userTable.getTableId());
      if (current.isPresent()) {
        UserTableRow update =
            current.get().toBuilder().metadataLocation(userTable.getMetadataLocation()).build();
        if (htsJdbcRepository.updateMetadataIfCurrent(
                update, userTable.getExpectedMetadataLocation())
            == 1) {
          return Pair.of(userTablesMapper.toUserTableDto(update), true);
        }
      }
      throw new EntityConcurrentModificationException(
          userTablesMapper.fromUserTableToRowKey(userTable).toString(),
          new CommitFailedException(
              "The table metadata changed before the conditional lock was saved"));
    }
    return persistTypedEntity(userTable, EntityType.TABLE);
  }

  /**
   * The one write primitive both named entry points share. The type comes from the caller that
   * named it, never from the transport object, so no direct Java caller can violate either method's
   * invariant.
   */
  private Pair<UserTableDto, Boolean> persistTypedEntity(
      UserTable userTable, EntityType entityType) {
    Optional<UserTableRow> existingUserTableRow =
        htsJdbcRepository.findByDatabaseIdIgnoreCaseAndTableIdIgnoreCase(
            userTable.getDatabaseId(), userTable.getTableId());

    // Before any version mapping: a wrong-type collision is not a stale write, and the conflict
    // names the occupant rather than the requested type.
    if (existingUserTableRow.isPresent()
        && existingUserTableRow.get().getEntityType() != entityType) {
      throw new AlreadyExistsException(
          existingUserTableRow.get().getEntityType().name(),
          userTable.getDatabaseId() + "." + userTable.getTableId());
    }

    // Overwritten before mapping, so no transport spelling reaches the enum boundary.
    UserTable stampedEntity = userTable.toBuilder().entityType(entityType.name()).build();
    UserTableRow targetUserTableRow =
        userTablesMapper.toUserTableRow(stampedEntity, existingUserTableRow);
    UserTableDto returnedDto;

    try {
      returnedDto = userTablesMapper.toUserTableDto(htsJdbcRepository.save(targetUserTableRow));
    } catch (CommitFailedException
        | ObjectOptimisticLockingFailureException
        | DataIntegrityViolationException e) {
      throw new EntityConcurrentModificationException(
          String.format(
              "databaseId : %s, tableId : %s, version: %s %s",
              targetUserTableRow.getDatabaseId(),
              targetUserTableRow.getTableId(),
              targetUserTableRow.getVersion(),
              "The requested user table has been modified/created by other processes."),
          userTablesMapper.fromUserTableToRowKey(userTable).toString(),
          e);
    }

    return Pair.of(returnedDto, existingUserTableRow.isPresent());
  }

  /**
   * Renames a user table within the same database.
   *
   * @param fromDatabaseId The databaseId of the row to rename.
   * @param fromTableId The tableId of the row to rename.
   * @param toDatabaseId Until rename support across databases is supported, this should be the same
   *     as fromDatabaseId
   * @param toTableId The new tableId of the renamed row.
   * @param metadataLocation The new metadata file of the table with updated table properties that
   *     match the new tableId
   */
  @Override
  public void renameUserTable(
      String fromDatabaseId,
      String fromTableId,
      String toDatabaseId,
      String toTableId,
      String metadataLocation) {
    // No source precheck: the conditional update is the check, closing the TOCTOU window for the
    // source's type and existence.
    // TODO: it does not close the version window. The statement carries no version predicate, so a
    // writer committing between a caller's read and this rename is overwritten silently.
    try {
      log.info(
          "Renaming user table from {}.{} to {}.{}",
          fromDatabaseId,
          fromTableId,
          toTableId,
          toDatabaseId);
      // Use fromDatabaseId for destination db to preserve the original case of the database
      // TODO: Use toDataBaseId for destination instead of fromDatabaseId once rename across
      // databases is supported
      if (htsJdbcRepository.renameTableId(
              fromDatabaseId, fromTableId, fromDatabaseId, toTableId, metadataLocation)
          == 0) {
        throw new NoSuchUserTableException(fromDatabaseId, fromTableId);
      }
    } catch (DataIntegrityViolationException e) {
      throw new AlreadyExistsException("Table", toTableId);
    }
  }

  /**
   * When true, a hard delete also copies the table row to the soft-deleted store, with purgeAfterMs
   * equal to deletedAtMs. That equality marks a hard-delete copy: restore refuses it on every host,
   * whatever its clock, and the cutoff purge of /hts/tables/purge keeps it. Only the purge of one
   * version deletes it, after a purge job has cleaned its files. Default false: a hard delete keeps
   * no copy.
   */
  @Value("${housetables.soft-delete.archive-every-delete:false}")
  boolean archiveEveryDelete;

  @Override
  @Transactional
  public Optional<Long> deleteUserTable(String databaseId, String tableId, boolean isSoftDelete) {
    UserTableRowPrimaryKey key =
        UserTableRowPrimaryKey.builder().databaseId(databaseId).tableId(tableId).build();
    if (!isSoftDelete && !archiveEveryDelete) {
      if (htsJdbcRepository.deleteTableById(key) == 0) {
        throw new NoSuchUserTableException(databaseId, tableId);
      }
      return Optional.empty();
    }
    // Table-scoped, never the neutral read: a view copied into that store would restore as one.
    // The read locks the row until commit. A version check alone misses a drop and re-create at
    // this key, because the new row starts at the same version and the delete would remove it.
    UserTableRow existingTable =
        htsJdbcRepository
            .findTableForUpdate(databaseId, tableId)
            .orElseThrow(() -> new NoSuchUserTableException(databaseId, tableId));
    // The mapper copies the version of the live row. A null version makes save insert the copy;
    // with a version, save merges it into an earlier copy that has the same key.
    SoftDeletedUserTableRow archived =
        withUnusedDeletedAtMs(
            softDeletedUserTablesMapper
                .toSoftDeletedUserTableRow(existingTable)
                .toBuilder()
                .version(null)
                .build());
    if (!isSoftDelete) {
      archived = archived.toBuilder().purgeAfterMs(archived.getDeletedAtMs()).build();
    }
    softDeletedHtsJdbcRepository.save(archived);
    // The lock makes the version check redundant; it stays as a second guard. If it fails, the
    // throw rolls the archive back, so the soft-deleted copy is never staler than the row.
    if (htsJdbcRepository.deleteTableByIdAndVersion(key, existingTable.getVersion()) == 0) {
      String detail =
          String.format(
              "databaseId : %s, tableId : %s, version: %s %s",
              databaseId,
              tableId,
              existingTable.getVersion(),
              "The user table was modified or deleted by another process during the delete.");
      throw new EntityConcurrentModificationException(
          databaseId + "." + tableId, detail, new IllegalStateException(detail));
    }
    return Optional.of(archived.getDeletedAtMs());
  }

  /**
   * Moves deletedAtMs, and purgeAfterMs with it, forward until no copy of the table has that key.
   * Two deletes of one name in the same millisecond, with a create between them, would otherwise
   * get the same key. The row lock orders the deletes of one name, so this read sees the copy of an
   * earlier delete.
   */
  private SoftDeletedUserTableRow withUnusedDeletedAtMs(SoftDeletedUserTableRow archived) {
    SoftDeletedUserTableRow candidate = archived;
    while (softDeletedHtsJdbcRepository.existsById(
        SoftDeletedUserTableRowPrimaryKey.builder()
            .databaseId(candidate.getDatabaseId())
            .tableId(candidate.getTableId())
            .deletedAtMs(candidate.getDeletedAtMs())
            .build())) {
      candidate =
          candidate
              .toBuilder()
              .deletedAtMs(candidate.getDeletedAtMs() + 1)
              .purgeAfterMs(candidate.getPurgeAfterMs() + 1)
              .build();
    }
    return candidate;
  }

  /**
   * Moves a soft deleted user table back to the user tables repository.
   *
   * @param databaseId
   * @param tableId
   * @param deletedAt
   * @return
   */
  @Override
  @Transactional
  public UserTableDto restoreUserTable(String databaseId, String tableId, Long deletedAt) {
    // Fails fast when the key is already occupied; the insert below guards against a row created
    // after this read.
    Optional<UserTableDto> existingUserTable =
        htsJdbcRepository
            .findByDatabaseIdIgnoreCaseAndTableIdIgnoreCase(databaseId, tableId)
            .map(userTablesMapper::toUserTableDto);
    if (existingUserTable.isPresent()) {
      // If the table already exists, we throw an exception
      throw new AlreadyExistsException("Table", existingUserTable.get().getTableId());
    }
    SoftDeletedUserTableRowPrimaryKey softDeletedTableKey =
        SoftDeletedUserTableRowPrimaryKey.builder()
            .databaseId(databaseId)
            .tableId(tableId)
            .deletedAtMs(deletedAt)
            .build();
    SoftDeletedUserTableRow existingSoftDeletedTable =
        softDeletedHtsJdbcRepository
            .findById(softDeletedTableKey)
            .orElseThrow(
                () -> new NoSuchSoftDeletedUserTableException(databaseId, tableId, deletedAt));

    // An expired version may already be partly purged, so it is never brought back. A hard-delete
    // copy (purgeAfterMs <= deletedAtMs) is refused without the clock of this host, which can lag
    // the host that wrote the copy.
    Long purgeAfterMs = existingSoftDeletedTable.getPurgeAfterMs();
    if (purgeAfterMs != null
        && (purgeAfterMs <= existingSoftDeletedTable.getDeletedAtMs()
            || purgeAfterMs <= System.currentTimeMillis())) {
      throw new NoSuchSoftDeletedUserTableException(
          databaseId,
          tableId,
          deletedAt,
          String.format(
              "Soft deleted user table %s.%s with deletedAtMs %d expired at purgeAfterMs %d and"
                  + " cannot be restored",
              databaseId, tableId, deletedAt, purgeAfterMs),
          null);
    }

    // Claims the version before the insert: a concurrent restore or purge of it deletes 0 rows. The
    // delete also refuses a version that expired since the read or that a purge job claimed, so a
    // restore that stalled after the check above cannot bring back a table whose files a purge job
    // deletes.
    if (softDeletedHtsJdbcRepository.deleteRestorableByDatabaseIdTableIdDeletedAt(
            databaseId, tableId, deletedAt, System.currentTimeMillis())
        == 0) {
      throw new NoSuchSoftDeletedUserTableException(databaseId, tableId, deletedAt);
    }
    try {
      return userTablesMapper.toUserTableDto(
          htsJdbcRepository.insertTable(userTablesMapper.toUserTableRow(existingSoftDeletedTable)));
    } catch (DuplicateKeyException e) {
      throw new AlreadyExistsException("Table", existingSoftDeletedTable.getTableId(), e);
    }
  }

  /**
   * Deletes all soft deleted user tables for a given databaseId and tableId that have a
   * purgeAfterMs earlier than purgeAfterMs. Hard-delete copies are kept: this path removes only the
   * catalog rows, and a purge job must clean the files of a hard-delete copy before the purge of
   * one version removes it.
   *
   * @param databaseId The database ID of the soft deleted user table.
   * @param tableId The table ID of the soft deleted user table.
   * @param purgeAfterMs The timestamp in milliseconds after which all soft deleted user tables
   *     should be deleted. If null, all soft deleted user tables for the given databaseId and
   *     tableId will be deleted, except hard-delete copies.
   */
  @Override
  public void purgeSoftDeletedUserTables(String databaseId, String tableId, Long purgeAfterMs) {
    if (purgeAfterMs == null) {
      softDeletedHtsJdbcRepository.deleteAllButHardDeleteCopiesByDatabaseIdTableId(
          databaseId, tableId);
    } else {
      softDeletedHtsJdbcRepository.deleteByDatabaseIdTableIdPurgeAfterMs(
          databaseId, tableId, purgeAfterMs);
    }
  }

  /**
   * Deletes one expired version. Purge and restore must each delete the same archived row to
   * succeed, so only one can claim it.
   */
  @Override
  public PurgeResult purgeSoftDeletedUserTable(
      String databaseId, String tableId, long deletedAtMs) {
    if (softDeletedHtsJdbcRepository.deleteExpiredByDatabaseIdTableIdDeletedAt(
            databaseId, tableId, deletedAtMs, System.currentTimeMillis())
        == 1) {
      return PurgeResult.DELETED;
    }
    boolean exists =
        softDeletedHtsJdbcRepository.existsById(
            SoftDeletedUserTableRowPrimaryKey.builder()
                .databaseId(databaseId)
                .tableId(tableId)
                .deletedAtMs(deletedAtMs)
                .build());
    return exists ? PurgeResult.NOT_EXPIRED : PurgeResult.NOT_FOUND;
  }

  /**
   * Claims one expired version for a purge job. The claim and the delete of a restore lock the same
   * row, and each refuses the row that the other changed, so only one of them succeeds.
   */
  @Override
  public PurgeClaimResult claimSoftDeletedUserTableForPurge(
      String databaseId, String tableId, long deletedAtMs) {
    if (softDeletedHtsJdbcRepository.claimExpiredForPurge(
            databaseId, tableId, deletedAtMs, System.currentTimeMillis())
        == 1) {
      return PurgeClaimResult.CLAIMED;
    }
    boolean exists =
        softDeletedHtsJdbcRepository.existsById(
            SoftDeletedUserTableRowPrimaryKey.builder()
                .databaseId(databaseId)
                .tableId(tableId)
                .deletedAtMs(deletedAtMs)
                .build());
    return exists ? PurgeClaimResult.NOT_EXPIRED : PurgeClaimResult.NOT_FOUND;
  }

  @Override
  public ExpiredTablesPage getExpiredSoftDeletedTables(
      long expiredAsOfMs, int size, Optional<ExpiredTableCursor> cursor) {
    // The clock bound applies to every page, so a cursor cannot move the cutoff past it.
    long cutoff = Math.min(expiredAsOfMs, System.currentTimeMillis() - expiredListSafetyMarginMs);
    if (cursor.isPresent()) {
      cutoff = Math.min(cutoff, cursor.get().getExpiredAsOfMs());
    }
    // One row more than the page shows if a next page exists.
    Pageable pageable =
        PageRequest.of(
            0, size + 1, Sort.by("purgeAfterMs", "databaseId", "tableId", "deletedAtMs"));
    List<SoftDeletedUserTableRow> rows =
        softDeletedHtsJdbcRepository.findExpiredAfter(
            cutoff,
            cursor.map(ExpiredTableCursor::getPurgeAfterMs).orElse(null),
            cursor.map(ExpiredTableCursor::getDatabaseId).orElse(null),
            cursor.map(ExpiredTableCursor::getTableId).orElse(null),
            cursor.map(ExpiredTableCursor::getDeletedAtMs).orElse(null),
            pageable);
    Optional<ExpiredTableCursor> next = Optional.empty();
    if (rows.size() > size) {
      rows = rows.subList(0, size);
      SoftDeletedUserTableRow last = rows.get(size - 1);
      next =
          Optional.of(
              ExpiredTableCursor.builder()
                  .expiredAsOfMs(cutoff)
                  .purgeAfterMs(last.getPurgeAfterMs())
                  .databaseId(last.getDatabaseId())
                  .tableId(last.getTableId())
                  .deletedAtMs(last.getDeletedAtMs())
                  .build());
    }
    return ExpiredTablesPage.builder()
        .results(
            rows.stream()
                .map(softDeletedUserTablesMapper::toUserTableDto)
                .collect(Collectors.toList()))
        .next(next)
        .build();
  }

  @Override
  public Page<UserTableDto> getAllSoftDeletedTables(
      UserTable userTable, int page, int size, String sortBy) {
    METRICS_REPORTER.count(MetricsConstant.HTS_PAGE_SEARCH_TABLES_REQUEST);
    Pageable pageable = createPageable(page, size, sortBy, "tableId");
    return METRICS_REPORTER.executeWithStats(
        () ->
            softDeletedHtsJdbcRepository
                .findAllByFilters(
                    userTable.getDatabaseId(),
                    userTable.getTableId(),
                    userTable.getPurgeAfterMs(),
                    pageable)
                .map(
                    softDeletedUserTableRow ->
                        softDeletedUserTablesMapper.toUserTableDto(softDeletedUserTableRow)),
        MetricsConstant.HTS_PAGE_SEARCH_TABLES_TIME);
  }

  private Page<UserTableRow> findViewRows(UserViewQuery query, Pageable pageable) {
    return query.getTableIdPattern().isPresent()
        ? htsJdbcRepository.findAllViewsByDatabaseIdAndTableIdLikeAllIgnoreCase(
            query.getDatabaseId().orElse(null), query.getTableIdPattern().get(), pageable)
        : htsJdbcRepository.findAllViewsByFilters(
            query.getDatabaseId().orElse(null), null, null, null, null, null, pageable);
  }

  private List<UserTableDto> listDatabases() {
    METRICS_REPORTER.count(MetricsConstant.HTS_LIST_DATABASES_REQUEST);
    return METRICS_REPORTER.executeWithStats(
        () ->
            StreamSupport.stream(
                    htsJdbcRepository.findAllDistinctDatabaseIds().spliterator(), false)
                .map(databaseId -> UserTableDto.builder().databaseId(databaseId).build())
                .collect(Collectors.toList()),
        MetricsConstant.HTS_LIST_DATABASES_TIME);
  }

  private Page<UserTableDto> listDatabases(int page, int size, String sortBy) {
    METRICS_REPORTER.count(MetricsConstant.HTS_PAGE_DATABASES_REQUEST);
    Pageable pageable = createPageable(page, size, sortBy, "databaseId");
    return METRICS_REPORTER.executeWithStats(
        () ->
            htsJdbcRepository
                .findAllDistinctDatabaseIds(null, pageable)
                .map(databaseId -> UserTableDto.builder().databaseId(databaseId).build()),
        MetricsConstant.HTS_PAGE_DATABASES_TIME);
  }

  private List<UserTableDto> listTables(UserTable userTable) {
    METRICS_REPORTER.count(MetricsConstant.HTS_LIST_TABLES_REQUEST);
    return METRICS_REPORTER.executeWithStats(
        () ->
            StreamSupport.stream(
                    htsJdbcRepository
                        .findAllTablesByFilters(
                            userTable.getDatabaseId(), null, null, null, null, null)
                        .spliterator(),
                    false)
                .map(userTablesMapper::toUserTableDto)
                .collect(Collectors.toList()),
        MetricsConstant.HTS_LIST_TABLES_TIME);
  }

  private Page<UserTableDto> listTables(UserTable userTable, int page, int size, String sortBy) {
    METRICS_REPORTER.count(MetricsConstant.HTS_PAGE_TABLES_REQUEST);
    Pageable pageable = createPageable(page, size, sortBy, "tableId");
    return METRICS_REPORTER.executeWithStats(
        () ->
            htsJdbcRepository
                .findAllTablesByFilters(
                    userTable.getDatabaseId(), null, null, null, null, null, pageable)
                .map(userTablesMapper::toUserTableDto),
        MetricsConstant.HTS_PAGE_TABLES_TIME);
  }

  private List<UserTableDto> listTablesWithPattern(UserTable userTable) {
    METRICS_REPORTER.count(MetricsConstant.HTS_LIST_TABLES_REQUEST);
    return METRICS_REPORTER.executeWithStats(
        () ->
            StreamSupport.stream(
                    htsJdbcRepository
                        .findAllTablesByDatabaseIdAndTableIdLikeAllIgnoreCase(
                            userTable.getDatabaseId(), userTable.getTableId())
                        .spliterator(),
                    false)
                .map(userTablesMapper::toUserTableDto)
                .collect(Collectors.toList()),
        MetricsConstant.HTS_LIST_TABLES_TIME);
  }

  private Page<UserTableDto> listTablesWithPattern(
      UserTable userTable, int page, int size, String sortBy) {
    METRICS_REPORTER.count(MetricsConstant.HTS_PAGE_TABLES_REQUEST);
    Pageable pageable = createPageable(page, size, sortBy, "tableId");
    return METRICS_REPORTER.executeWithStats(
        () ->
            htsJdbcRepository
                .findAllTablesByDatabaseIdAndTableIdLikeAllIgnoreCase(
                    userTable.getDatabaseId(), userTable.getTableId(), pageable)
                .map(userTablesMapper::toUserTableDto),
        MetricsConstant.HTS_PAGE_TABLES_TIME);
  }

  private Page<UserTableDto> searchTables(UserTable userTable, int page, int size, String sortBy) {
    METRICS_REPORTER.count(MetricsConstant.HTS_PAGE_SEARCH_TABLES_REQUEST);
    Pageable pageable = createPageable(page, size, sortBy, "tableId");
    log.warn(
        "Reaching general search for user table which is not expected: {}", userTable.toJson());
    return METRICS_REPORTER.executeWithStats(
        () ->
            htsJdbcRepository
                .findAllTablesByFilters(
                    userTable.getDatabaseId(),
                    userTable.getTableId(),
                    userTable.getTableVersion(),
                    userTable.getMetadataLocation(),
                    userTable.getStorageType(),
                    userTable.getCreationTime(),
                    pageable)
                .map(userTablesMapper::toUserTableDto),
        MetricsConstant.HTS_PAGE_SEARCH_TABLES_TIME);
  }

  private List<UserTableDto> searchTables(UserTable userTable) {
    METRICS_REPORTER.count(MetricsConstant.HTS_GENERAL_SEARCH_REQUEST);
    log.warn(
        "Reaching general search for user table which is not expected: {}", userTable.toJson());
    return METRICS_REPORTER.executeWithStats(
        () ->
            StreamSupport.stream(
                    htsJdbcRepository
                        .findAllTablesByFilters(
                            userTable.getDatabaseId(),
                            userTable.getTableId(),
                            userTable.getTableVersion(),
                            userTable.getMetadataLocation(),
                            userTable.getStorageType(),
                            userTable.getCreationTime())
                        .spliterator(),
                    false)
                .map(userTablesMapper::toUserTableDto)
                .collect(Collectors.toList()),
        MetricsConstant.HTS_SEARCH_TABLES_TIME);
  }

  private boolean isListDatabases(UserTable userTable) {
    return isNonKeyFieldsNullForUserTable(userTable)
        && userTable.getDatabaseId() == null
        && userTable.getTableId() == null;
  }

  private boolean isListTables(UserTable userTable) {
    return isNonKeyFieldsNullForUserTable(userTable)
        && userTable.getDatabaseId() != null
        && userTable.getTableId() == null;
  }

  private boolean isListTablesWithPattern(UserTable userTable) {
    return isNonKeyFieldsNullForUserTable(userTable)
        && userTable.getDatabaseId() != null
        && userTable.getTableId() != null;
  }

  private boolean isNonKeyFieldsNullForUserTable(UserTable userTable) {
    return userTable.getTableVersion() == null
        && userTable.getMetadataLocation() == null
        && userTable.getStorageType() == null
        && userTable.getCreationTime() == null;
  }
}
