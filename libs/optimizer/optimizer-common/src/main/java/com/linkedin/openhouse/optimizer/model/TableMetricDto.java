package com.linkedin.openhouse.optimizer.model;

import com.linkedin.openhouse.optimizer.db.TableMetricsRow;
import java.time.Instant;
import lombok.Builder;
import lombok.NonNull;
import lombok.Value;

/**
 * Internal-model representation of an enriched per-table maintenance metric. The optimizer persists
 * current state to {@code table_metrics} inside its database transaction; after commit, {@link
 * com.linkedin.openhouse.optimizer.metrics.TableMetricsPublisher} fans out to external sinks (e.g.
 * Kafka for InLogs / Kafka ETL).
 */
@Value
@Builder(toBuilder = true)
public class TableMetricDto {

  String cluster;
  @NonNull String tableUuid;
  @NonNull String databaseName;
  @NonNull String tableName;
  @NonNull String source;
  @NonNull Instant observedAt;
  @NonNull String metric;
  Double value;
  @NonNull String unit;
  String jobId;

  /** Convert to the DB-layer JPA entity. */
  public TableMetricsRow toRow() {
    return TableMetricsRow.builder()
        .tableUuid(tableUuid)
        .source(source)
        .metric(metric)
        .databaseName(databaseName)
        .tableName(tableName)
        .value(value)
        .unit(unit)
        .observedAt(observedAt)
        .jobId(jobId)
        .build();
  }

  /** Build the internal-model DTO from a DB-layer JPA entity. */
  public static TableMetricDto fromRow(@NonNull TableMetricsRow row) {
    return TableMetricDto.builder()
        .tableUuid(row.getTableUuid())
        .databaseName(row.getDatabaseName())
        .tableName(row.getTableName())
        .source(row.getSource())
        .observedAt(row.getObservedAt())
        .metric(row.getMetric())
        .value(row.getValue())
        .unit(row.getUnit())
        .jobId(row.getJobId())
        .build();
  }
}
