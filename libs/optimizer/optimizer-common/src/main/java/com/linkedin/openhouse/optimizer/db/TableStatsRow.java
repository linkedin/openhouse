package com.linkedin.openhouse.optimizer.db;

import com.vladmihalcea.hibernate.type.json.JsonStringType;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import javax.persistence.Column;
import javax.persistence.Entity;
import javax.persistence.Id;
import javax.persistence.Index;
import javax.persistence.Table;
import lombok.AccessLevel;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.NoArgsConstructor;
import org.hibernate.annotations.Type;
import org.hibernate.annotations.TypeDef;

/**
 * JPA entity representing a per-table stats snapshot in the optimizer DB.
 *
 * <p>Written by the Tables Service on every Iceberg commit. Read by the Analyzer directly via JPA
 * to enumerate tables and check scheduling eligibility.
 *
 * <p>Self-contained DB-layer type. Holds the point-in-time {@link SnapshotMetrics} and the table's
 * snapshots and refs as of the newest upsert. Per-commit deltas live exclusively on {@link
 * TableStatsHistoryRow} and are not aggregated here.
 */
@TypeDef(name = "json", typeClass = JsonStringType.class)
@Entity
@Table(
    name = "table_stats",
    indexes = {@Index(name = "idx_ts_db_table", columnList = "database_name, table_name")})
@Getter
@EqualsAndHashCode
@Builder(toBuilder = true)
@NoArgsConstructor(access = AccessLevel.PROTECTED)
@AllArgsConstructor(access = AccessLevel.PROTECTED)
public class TableStatsRow {

  /** Stable Iceberg table UUID. Primary key. */
  @Id
  @Column(name = "table_uuid", nullable = false, length = 36)
  private String tableUuid;

  /** Denormalized database name. */
  @Column(name = "database_name", nullable = false, length = 128)
  private String databaseName;

  /** Denormalized table name. */
  @Column(name = "table_name", nullable = false, length = 128)
  private String tableName;

  /** Latest snapshot fields. Stored as a JSON blob in the {@code snapshot} column. */
  @Type(type = "json")
  @Column(name = "snapshot", columnDefinition = "TEXT")
  private SnapshotMetrics snapshot;

  /** Current table-property map (e.g. maintenance opt-in flags). Stored as JSON. */
  @Type(type = "json")
  @Column(name = "table_properties", columnDefinition = "TEXT")
  private Map<String, String> tableProperties;

  /**
   * Every snapshot the table's metadata retains, as of the newest upsert. Stored as JSON in a
   * MEDIUMTEXT column, since a table can retain more snapshots than fit in TEXT's 64 KB. Null for a
   * row stored without snapshots.
   */
  @Type(type = "json")
  @Column(name = "snapshots", columnDefinition = "MEDIUMTEXT")
  private List<Snapshot> snapshots;

  /**
   * Every branch and tag of the table, as of the newest upsert. Stored as JSON. Null for a row
   * stored without refs.
   */
  @Type(type = "json")
  @Column(name = "refs", columnDefinition = "TEXT")
  private List<SnapshotRef> refs;

  /** Set on every upsert. Used for stats pipeline staleness monitoring. */
  @Column(name = "updated_at", nullable = false, columnDefinition = "TIMESTAMP(6)")
  private Instant updatedAt;
}
