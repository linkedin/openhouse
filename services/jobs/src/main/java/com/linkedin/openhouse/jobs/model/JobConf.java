package com.linkedin.openhouse.jobs.model;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import lombok.AccessLevel;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.NoArgsConstructor;

@Builder
@Getter
@EqualsAndHashCode
@NoArgsConstructor(access = AccessLevel.PROTECTED)
@AllArgsConstructor(access = AccessLevel.PROTECTED)
public class JobConf {
  private JobType jobType;
  private String proxyUser;
  @Builder.Default private Map<String, String> executionConf = new HashMap<>();
  @Builder.Default private List<String> args = new ArrayList<>();

  public enum JobType {
    NO_OP,
    SQL_TEST,
    RETENTION,
    ORPHAN_FILES_DELETION,
    /**
     * Multi-table orphan-files-deletion. One Spark job processes a list of tables grouped by
     * database — bin-packing happens scheduler-side. See {@code
     * BatchedOrphanFilesDeletionSparkApp}.
     */
    ORPHAN_FILES_DELETION_BATCH,
    SNAPSHOTS_EXPIRATION,
    /**
     * Multi-table snapshot expiration. One Spark job expires snapshots for a list of tables that
     * the optimizer scheduler bin-packed (by table size) into a single batch. See {@code
     * BatchedSnapshotExpirationSparkApp}.
     */
    SNAPSHOT_EXPIRATION_BATCH,
    /**
     * Daily snapshot expiration reconciliation and audit of whole databases. See {@code
     * SnapshotExpirationReconciliationSparkApp}.
     */
    SNAPSHOT_EXPIRATION_RECONCILIATION,
    STAGED_FILES_DELETION,
    DATA_COMPACTION,
    ORPHAN_DIRECTORY_DELETION,
    TABLE_STATS_COLLECTION,
    /**
     * Multi-table table-stats-collection. One Spark job collects stats for a list of tables that
     * the optimizer scheduler bin-packed (by file count) into a single batch. See {@code
     * BatchedTableStatsCollectionSparkApp}.
     */
    TABLE_STATS_COLLECTION_BATCH,
    DATA_LAYOUT_STRATEGY_GENERATION,
    DATA_LAYOUT_STRATEGY_EXECUTION,
    REPLICATION,
    SORT_STATS_COLLECTION,
    TABLE_DIRECTORY_DELETION
  }
}
