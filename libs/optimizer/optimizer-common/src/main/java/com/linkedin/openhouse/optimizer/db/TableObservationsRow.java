package com.linkedin.openhouse.optimizer.db;

import java.time.Instant;
import javax.persistence.Column;
import javax.persistence.Entity;
import javax.persistence.EnumType;
import javax.persistence.Enumerated;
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
 * JPA entity holding the latest per-table maintenance observation for a given {@code (table_uuid,
 * operation_type, metric)}.
 *
 * <p>Upserted in place as workers report observations on their optimizer callback. A dedicated
 * 5-minute exporter CronJob reads {@code idx_tobs_export} to compute exact table-level counts by
 * {@code (operation_type, metric)} for MDM/Observe without scanning {@code table_operations}.
 */
@Entity
@IdClass(TableObservationId.class)
@Table(
    name = "table_observations",
    indexes = {
      @Index(name = "idx_tobs_table_uuid", columnList = "table_uuid"),
      @Index(name = "idx_tobs_export", columnList = "operation_type, metric, observed_at, value")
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

  /** Maintenance operation type that produced this observation. */
  @Id
  @Enumerated(EnumType.STRING)
  @Column(name = "operation_type", nullable = false, length = 50)
  private OperationType operationType;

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

  /** Unit of {@link #value}. */
  @Enumerated(EnumType.STRING)
  @Column(name = "unit", nullable = false, length = 16)
  private ObservationUnit unit;

  /** When the observation was taken. Used for freshness evaluation ({@code max_age}). */
  @Column(name = "observed_at", nullable = false, columnDefinition = "TIMESTAMP(6)")
  private Instant observedAt;

  /** Optional Spark job ID for Operations drill-down. */
  @Column(name = "job_id", length = 255)
  private String jobId;
}
