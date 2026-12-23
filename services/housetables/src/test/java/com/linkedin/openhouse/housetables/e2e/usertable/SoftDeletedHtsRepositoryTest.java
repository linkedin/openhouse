package com.linkedin.openhouse.housetables.e2e.usertable;

import static com.linkedin.openhouse.housetables.model.TestHouseTableModelConstants.*;
import static org.assertj.core.api.Assertions.assertThat;

import com.linkedin.openhouse.common.test.cluster.PropertyOverrideContextInitializer;
import com.linkedin.openhouse.housetables.e2e.HtsDatabaseTestBase;
import com.linkedin.openhouse.housetables.model.SoftDeletedUserTableRow;
import com.linkedin.openhouse.housetables.model.SoftDeletedUserTableRowPrimaryKey;
import com.linkedin.openhouse.housetables.repository.impl.jdbc.SoftDeletedUserTableHtsJdbcRepository;
import java.time.Instant;
import java.util.List;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.test.context.ContextConfiguration;

@SpringBootTest
@ContextConfiguration(initializers = PropertyOverrideContextInitializer.class)
public class SoftDeletedHtsRepositoryTest extends HtsDatabaseTestBase {

  long deletedTimestamp = System.currentTimeMillis();

  SoftDeletedUserTableRow softDeletedUserTableRowTestTuple1_1 =
      SoftDeletedUserTableRow.builder()
          .databaseId(TEST_TUPLE_1_1.getDatabaseId())
          .tableId(TEST_TUPLE_1_1.getTableId())
          .version(0L)
          .metadataLocation(TEST_TUPLE_1_1.getTableLoc())
          .storageType(TEST_TUPLE_1_1.getStorageType())
          .deletedAtMs(deletedTimestamp)
          .purgeAfterMs(Instant.ofEpochMilli(deletedTimestamp).plusSeconds(3600).toEpochMilli())
          .build();

  @Autowired private SoftDeletedUserTableHtsJdbcRepository softDeletedUserTableHtsJdbcRepository;

  @Test
  public void testSoftDeleteExists() {
    softDeletedUserTableHtsJdbcRepository.save(softDeletedUserTableRowTestTuple1_1);

    // Validate is case insensitive
    SoftDeletedUserTableRowPrimaryKey key =
        SoftDeletedUserTableRowPrimaryKey.builder()
            .tableId(TEST_TUPLE_1_1.getTableId().toUpperCase())
            .databaseId(TEST_TUPLE_1_1.getDatabaseId())
            .deletedAtMs(deletedTimestamp)
            .build();
    assertThat(softDeletedUserTableHtsJdbcRepository.existsById(key)).isTrue();
  }

  @Test
  public void testSoftDeleteFindById() {
    softDeletedUserTableHtsJdbcRepository.save(softDeletedUserTableRowTestTuple1_1);

    // Validate is case insensitive
    SoftDeletedUserTableRowPrimaryKey key =
        SoftDeletedUserTableRowPrimaryKey.builder()
            .tableId(TEST_TUPLE_1_1.getTableId().toUpperCase())
            .databaseId(TEST_TUPLE_1_1.getDatabaseId())
            .deletedAtMs(deletedTimestamp)
            .build();
    assertThat(softDeletedUserTableHtsJdbcRepository.findById(key)).isPresent();
  }

  @Test
  public void testPurgeSoftDeletedTablesWithPurgeAfterMs() {
    softDeletedUserTableHtsJdbcRepository.save(softDeletedUserTableRowTestTuple1_1);
    SoftDeletedUserTableRow tableWithLongerTTL =
        softDeletedUserTableRowTestTuple1_1
            .toBuilder()
            .purgeAfterMs(Instant.ofEpochMilli(deletedTimestamp).plusSeconds(10000).toEpochMilli())
            .deletedAtMs(deletedTimestamp + 1)
            .build();
    softDeletedUserTableHtsJdbcRepository.save(tableWithLongerTTL);
    String otherTableId = TEST_TUPLE_1_1.getTableId() + "_2";
    SoftDeletedUserTableRow tableWithSeparateTableName =
        softDeletedUserTableRowTestTuple1_1.toBuilder().tableId(otherTableId).build();
    softDeletedUserTableHtsJdbcRepository.save(tableWithSeparateTableName);
    // Validate is case insensitive
    SoftDeletedUserTableRowPrimaryKey key =
        SoftDeletedUserTableRowPrimaryKey.builder()
            .tableId(TEST_TUPLE_1_1.getTableId().toUpperCase())
            .databaseId(TEST_TUPLE_1_1.getDatabaseId())
            .deletedAtMs(deletedTimestamp)
            .build();

    // Does not delete any soft deleted user tables because purgeAfterMs
    Assertions.assertDoesNotThrow(
        () ->
            softDeletedUserTableHtsJdbcRepository.deleteByDatabaseIdTableIdPurgeAfterMs(
                TEST_TUPLE_1_1.getDatabaseId(), TEST_TUPLE_1_1.getTableId(), deletedTimestamp));

    Assertions.assertEquals(
        3,
        softDeletedUserTableHtsJdbcRepository
            .findAllByFilters(TEST_TUPLE_1_1.getDatabaseId(), null, null, Pageable.ofSize(10))
            .getTotalElements());
    // Does not delete any soft deleted user tables because purgeAfterMs
    Assertions.assertDoesNotThrow(
        () ->
            softDeletedUserTableHtsJdbcRepository.deleteByDatabaseIdTableIdPurgeAfterMs(
                TEST_TUPLE_1_1.getDatabaseId(),
                otherTableId,
                Instant.ofEpochMilli(deletedTimestamp).plusSeconds(3601).toEpochMilli()));

    Assertions.assertEquals(
        0,
        softDeletedUserTableHtsJdbcRepository
            .findAllByFilters(
                TEST_TUPLE_1_1.getDatabaseId(), otherTableId, null, Pageable.ofSize(10))
            .getTotalElements());

    Assertions.assertDoesNotThrow(
        () ->
            softDeletedUserTableHtsJdbcRepository.deleteByDatabaseIdTableIdPurgeAfterMs(
                TEST_TUPLE_1_1.getDatabaseId(),
                TEST_TUPLE_1_1.getTableId(),
                Instant.ofEpochMilli(deletedTimestamp).plusSeconds(100000).toEpochMilli()));

    Assertions.assertEquals(
        0,
        softDeletedUserTableHtsJdbcRepository
            .findAllByFilters(TEST_TUPLE_1_1.getDatabaseId(), null, null, Pageable.ofSize(10))
            .getTotalElements());
  }

  /**
   * The conditional purge deletes only the row that matches every key part, and a version whose
   * purgeAfterMs equals now has expired. Each sibling is expired and differs in one key part.
   */
  @Test
  public void testDeleteExpiredMatchesTheWholeKeyAndIncludesTheExpiryInstant() {
    String databaseId = TEST_TUPLE_1_1.getDatabaseId();
    String tableId = TEST_TUPLE_1_1.getTableId();
    long purgeAfterMs = softDeletedUserTableRowTestTuple1_1.getPurgeAfterMs();
    SoftDeletedUserTableRow target = softDeletedUserTableRowTestTuple1_1;
    List<SoftDeletedUserTableRow> siblings =
        List.of(
            target.toBuilder().databaseId(databaseId + "_2").build(),
            target.toBuilder().tableId(tableId + "_2").build(),
            target.toBuilder().deletedAtMs(deletedTimestamp + 1).build());
    softDeletedUserTableHtsJdbcRepository.save(target);
    siblings.forEach(softDeletedUserTableHtsJdbcRepository::save);

    Assertions.assertEquals(
        0,
        softDeletedUserTableHtsJdbcRepository.deleteExpiredByDatabaseIdTableIdDeletedAt(
            databaseId, tableId, deletedTimestamp, purgeAfterMs - 1));
    Assertions.assertEquals(
        1,
        softDeletedUserTableHtsJdbcRepository.deleteExpiredByDatabaseIdTableIdDeletedAt(
            databaseId.toUpperCase(), tableId.toUpperCase(), deletedTimestamp, purgeAfterMs));

    assertThat(softDeletedUserTableHtsJdbcRepository.existsById(primaryKeyOf(target))).isFalse();
    for (SoftDeletedUserTableRow sibling : siblings) {
      assertThat(softDeletedUserTableHtsJdbcRepository.existsById(primaryKeyOf(sibling))).isTrue();
    }
  }

  /**
   * A purge claim makes a version a hard-delete copy, and the delete of a restore refuses it even
   * on a host whose clock lags far behind. That delete also refuses a version that expired at its
   * own clock.
   */
  @Test
  public void testRestoreDeleteRefusesAClaimedVersionWhateverTheClock() {
    String databaseId = TEST_TUPLE_1_1.getDatabaseId();
    String tableId = TEST_TUPLE_1_1.getTableId();
    long purgeAfterMs = softDeletedUserTableRowTestTuple1_1.getPurgeAfterMs();
    SoftDeletedUserTableRow claimed = softDeletedUserTableRowTestTuple1_1;
    SoftDeletedUserTableRow unclaimed =
        claimed.toBuilder().deletedAtMs(deletedTimestamp + 1).build();
    softDeletedUserTableHtsJdbcRepository.save(claimed);
    softDeletedUserTableHtsJdbcRepository.save(unclaimed);

    Assertions.assertEquals(
        0,
        softDeletedUserTableHtsJdbcRepository.claimExpiredForPurge(
            databaseId, tableId, deletedTimestamp, purgeAfterMs - 1));
    Assertions.assertEquals(
        1,
        softDeletedUserTableHtsJdbcRepository.claimExpiredForPurge(
            databaseId.toUpperCase(), tableId.toUpperCase(), deletedTimestamp, purgeAfterMs));
    Assertions.assertEquals(
        1,
        softDeletedUserTableHtsJdbcRepository.claimExpiredForPurge(
            databaseId, tableId, deletedTimestamp, purgeAfterMs));
    Assertions.assertEquals(
        deletedTimestamp,
        softDeletedUserTableHtsJdbcRepository
            .findById(primaryKeyOf(claimed))
            .get()
            .getPurgeAfterMs());

    Assertions.assertEquals(
        0,
        softDeletedUserTableHtsJdbcRepository.deleteRestorableByDatabaseIdTableIdDeletedAt(
            databaseId, tableId, deletedTimestamp, deletedTimestamp));
    assertThat(softDeletedUserTableHtsJdbcRepository.existsById(primaryKeyOf(claimed))).isTrue();

    Assertions.assertEquals(
        0,
        softDeletedUserTableHtsJdbcRepository.deleteRestorableByDatabaseIdTableIdDeletedAt(
            databaseId, tableId, deletedTimestamp + 1, purgeAfterMs));
    Assertions.assertEquals(
        1,
        softDeletedUserTableHtsJdbcRepository.deleteRestorableByDatabaseIdTableIdDeletedAt(
            databaseId, tableId, deletedTimestamp + 1, purgeAfterMs - 1));
  }

  private static SoftDeletedUserTableRowPrimaryKey primaryKeyOf(SoftDeletedUserTableRow row) {
    return SoftDeletedUserTableRowPrimaryKey.builder()
        .databaseId(row.getDatabaseId())
        .tableId(row.getTableId())
        .deletedAtMs(row.getDeletedAtMs())
        .build();
  }

  @Test
  public void testPurgeSoftDeletedTables() {
    softDeletedUserTableHtsJdbcRepository.save(softDeletedUserTableRowTestTuple1_1);
    SoftDeletedUserTableRow tableWithLongerTTL =
        softDeletedUserTableRowTestTuple1_1
            .toBuilder()
            .purgeAfterMs(Instant.ofEpochMilli(deletedTimestamp).plusSeconds(10000).toEpochMilli())
            .deletedAtMs(deletedTimestamp + 1)
            .build();
    softDeletedUserTableHtsJdbcRepository.save(tableWithLongerTTL);
    String otherTableId = TEST_TUPLE_1_1.getTableId() + "_2";
    SoftDeletedUserTableRow tableWithSeparateTableName =
        softDeletedUserTableRowTestTuple1_1.toBuilder().tableId(otherTableId).build();
    softDeletedUserTableHtsJdbcRepository.save(tableWithSeparateTableName);
    // Validate is case insensitive
    SoftDeletedUserTableRowPrimaryKey key =
        SoftDeletedUserTableRowPrimaryKey.builder()
            .tableId(TEST_TUPLE_1_1.getTableId().toUpperCase())
            .databaseId(TEST_TUPLE_1_1.getDatabaseId())
            .deletedAtMs(deletedTimestamp)
            .build();

    Assertions.assertDoesNotThrow(
        () ->
            softDeletedUserTableHtsJdbcRepository.deleteAllByDatabaseIdTableId(
                TEST_TUPLE_1_1.getDatabaseId(), TEST_TUPLE_1_1.getTableId()));

    // Only the table with the otherTableId would be left
    Page<SoftDeletedUserTableRow> results =
        softDeletedUserTableHtsJdbcRepository.findAllByFilters(
            TEST_TUPLE_1_1.getDatabaseId(), null, null, Pageable.ofSize(10));

    assertThat(1)
        .isEqualTo(
            softDeletedUserTableHtsJdbcRepository
                .findAllByFilters(TEST_TUPLE_1_1.getDatabaseId(), null, null, Pageable.ofSize(10))
                .getTotalElements());

    assertThat(results.get().findFirst().isPresent()).isTrue();
    assertThat(results.get().findFirst().get().getTableId().equals(otherTableId)).isTrue();
  }

  @Test
  public void searchSoftDeletedTablesByFilters() {
    softDeletedUserTableHtsJdbcRepository.save(softDeletedUserTableRowTestTuple1_1);
    SoftDeletedUserTableRow secondSoftDeletedUserTableRow =
        SoftDeletedUserTableRow.builder()
            .databaseId(TEST_TUPLE_1_1.getDatabaseId())
            .tableId(TEST_TUPLE_1_1.getTableId() + "_2")
            .version(0L)
            .metadataLocation(TEST_TUPLE_1_1.getTableLoc() + "_2")
            .storageType(TEST_TUPLE_1_1.getStorageType())
            .deletedAtMs(deletedTimestamp)
            .purgeAfterMs(Instant.ofEpochMilli(deletedTimestamp).plusSeconds(7200).toEpochMilli())
            .build();
    softDeletedUserTableHtsJdbcRepository.save(secondSoftDeletedUserTableRow);

    assertThat(
            softDeletedUserTableHtsJdbcRepository
                .findAllByFilters(
                    TEST_TUPLE_1_1.getDatabaseId(),
                    TEST_TUPLE_1_1.getTableId(),
                    null,
                    Pageable.ofSize(10))
                .getTotalElements())
        .isEqualTo(1);

    assertThat(
            softDeletedUserTableHtsJdbcRepository
                .findAllByFilters(TEST_TUPLE_1_1.getDatabaseId(), null, null, Pageable.ofSize(10))
                .getTotalElements())
        .isEqualTo(2);

    // Test filtering by TTL
    assertThat(
            softDeletedUserTableHtsJdbcRepository
                .findAllByFilters(null, null, 0L, Pageable.ofSize(10))
                .getTotalElements())
        .isEqualTo(0);

    assertThat(
            softDeletedUserTableHtsJdbcRepository
                .findAllByFilters(
                    null,
                    null,
                    Instant.ofEpochMilli(deletedTimestamp).plusSeconds(100000).toEpochMilli(),
                    Pageable.ofSize(10))
                .getTotalElements())
        .isEqualTo(2);

    Page<SoftDeletedUserTableRow> page =
        softDeletedUserTableHtsJdbcRepository.findAllByFilters(
            null,
            null,
            Instant.ofEpochMilli(deletedTimestamp).plusSeconds(7000).toEpochMilli(),
            Pageable.ofSize(10));
    assertThat(page.getTotalElements()).isEqualTo(1);
    assertThat(page.get().findFirst().isPresent()).isTrue();
    // Should return the first soft deleted table as it has a TTL of one hour
    assertThat(page.get().findFirst().get().getTableId().equals(TEST_TUPLE_1_1.getTableId()))
        .isTrue();
  }
}
