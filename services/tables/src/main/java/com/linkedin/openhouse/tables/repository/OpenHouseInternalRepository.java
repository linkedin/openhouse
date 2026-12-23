package com.linkedin.openhouse.tables.repository;

import com.linkedin.openhouse.common.exception.AlreadyExistsException;
import com.linkedin.openhouse.common.exception.HistoricPartitionColumnRemovedException;
import com.linkedin.openhouse.common.exception.InvalidSchemaEvolutionException;
import com.linkedin.openhouse.common.exception.RequestValidationFailureException;
import com.linkedin.openhouse.common.exception.TableCountLimitExceededException;
import com.linkedin.openhouse.common.exception.UnsupportedClientOperationException;
import com.linkedin.openhouse.internal.catalog.model.SoftDeletedTableDto;
import com.linkedin.openhouse.internal.catalog.model.SoftDeletedTablePrimaryKey;
import com.linkedin.openhouse.tables.model.TableDto;
import com.linkedin.openhouse.tables.model.TableDtoPrimaryKey;
import java.util.List;
import java.util.Optional;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.stereotype.Repository;

/**
 * Base interface for repository backed by OpenHouseInternalCatalog for storing and retrieving
 * {@link TableDto} object.
 */
@Repository
public interface OpenHouseInternalRepository {

  TableDto save(TableDto tableDto)
      throws AlreadyExistsException, HistoricPartitionColumnRemovedException,
          InvalidSchemaEvolutionException, RequestValidationFailureException,
          TableCountLimitExceededException, UnsupportedClientOperationException;

  Optional<TableDto> findById(TableDtoPrimaryKey tableDtoPrimaryKey);

  boolean existsById(TableDtoPrimaryKey tableDtoPrimaryKey);

  void deleteById(TableDtoPrimaryKey tableDtoPrimaryKey);

  void delete(TableDto entity);

  /**
   * Returns a lightweight {@link TableDto} that acts as a catalog-level reference to the table —
   * populated only with the identifiers, tableUUID, and the metadata.json location. Unlike {@link
   * #findById}, this does not parse the table's metadata.json, so it succeeds even when the
   * metadata is corrupted. Intended for paths (e.g. drop) that need only the reference, not the
   * full table state.
   */
  Optional<TableDto> findTableRefById(TableDtoPrimaryKey tableDtoPrimaryKey);

  List<TableDtoPrimaryKey> findAllIds();

  Page<TableDtoPrimaryKey> findAllIds(Pageable pageable);

  List<TableDto> searchTables(String databaseId);

  Page<TableDto> searchTables(String databaseId, Pageable pageable);

  /**
   * Paginated search that populates a caller-selected subset of fields on each returned {@link
   * TableDto}. Passing a null or empty {@code fields} list returns identifier-only results (same as
   * the two-arg overload).
   */
  Page<TableDto> searchTables(String databaseId, Pageable pageable, List<String> fields);

  /**
   * Drops the table as the requesting principal, allowing catalogs to impersonate that user while
   * purging storage.
   *
   * @param tableDtoPrimaryKey identifier of the table to drop
   * @param actingPrincipal identity of the user executing the drop, or null when the drop did not
   *     originate from an authenticated request
   */
  void deleteById(TableDtoPrimaryKey tableDtoPrimaryKey, String actingPrincipal);

  void rename(TableDtoPrimaryKey from, TableDtoPrimaryKey to);

  Page<SoftDeletedTableDto> searchSoftDeletedTables(
      String databaseId, String tableId, Pageable pageable);

  void purgeSoftDeletedTableById(TableDtoPrimaryKey tableDtoPrimaryKey, long purgeAfterMs);

  void restoreTable(SoftDeletedTablePrimaryKey softDeletedTablePrimaryKey)
      throws AlreadyExistsException, TableCountLimitExceededException;
}
