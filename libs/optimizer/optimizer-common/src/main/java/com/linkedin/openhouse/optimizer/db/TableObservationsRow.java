package com.linkedin.openhouse.optimizer.db;

import java.time.Instant;
import javax.persistence.Column;
import javax.persistence.Entity;
import javax.persistence.Id;
import javax.persistence.IdClass;
import javax.persistence.Index;
import javax.persistence.Table;
import lombok.AccessLevel;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.NoArgsConstructor;

/**
 * JPA entity holding the latest per-table observation for a given {@code (table_uuid, scope,
 * metric)}.
 *
 * <p>This table is a <strong>latest-state snapshot</strong>, not a time-series log: each new
 * observation overwrites the existing row in place for {@code (table_uuid, scope, metric)} so the
 * periodic exporter can scan {@code idx_table_observations_export} in O(tables) for MDM/Observe
 * without scanning {@code table_operations}. Historical time-series lives in external sinks (Kafka
 * / InLogs / ETL) and MDM.
 */
@Entity
@IdClass(TableObservationId.class)
@Table(
    name = "table_observations",
    indexes = {
      @Index(name = "idx_table_observations_table_uuid", columnList = "table_uuid"),
      @Index(
          name = "idx_table_observations_export",
          columnList = "scope, metric, observed_at, value")
    })
@Getter
@EqualsAndHashCode
@Builder(toBuilder = true)
@NoArgsConstructor(access = AccessLevel.PROTECTED)
@AllArgsConstructor(access = AccessLevel.PROTECTED)
public class TableObservationsRow {

  /** Stable table identity from the Tables Service. */
  @Id
  @Column(name = "table_uuid", nullable = false, length = 36)
  private String tableUuid;

  /**
   * Producer or domain scope (e.g. {@code ORPHAN_FILES_DELETION}, {@code TABLE_STATS_COLLECTION},
   * {@code DISK_INDEX}, {@code CLIENT_QUERY}).
   */
  @Id
  @Column(name = "scope", nullable = false, length = 50)
  private String scope;

  /** Metric name (e.g. {@code overdue_time}, {@code overdue_bytes}). */
  @Id
  @Column(name = "metric", nullable = false, length = 64)
  private String metric;

  /** Denormalized database name. */
  @Column(name = "database_name", nullable = false, length = 128)
  private String databaseName;

  /** Denormalized table name. */
  @Column(name = "table_name", nullable = false, length = 128)
  private String tableName;

  /**
   * Observed measurement value; {@code null} when a required state is missing (e.g. missing
   * replica).
   */
  @Column(name = "value")
  private Double value;

  /** Unit of {@link #value} (e.g. {@code ms}, {@code bytes}, {@code count}, {@code ratio}). */
  @Column(name = "unit", nullable = false, length = 16)
  private String unit;

  /** When the observation was taken. Used for freshness evaluation ({@code max_age}). */
  @Column(name = "observed_at", nullable = false, columnDefinition = "TIMESTAMP(6)")
  private Instant observedAt;

  /** Optional Spark job ID for Operations drill-down. */
  @Column(name = "job_id", length = 255)
  private String jobId;
}
