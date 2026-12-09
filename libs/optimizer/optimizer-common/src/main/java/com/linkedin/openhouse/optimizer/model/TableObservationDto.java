package com.linkedin.openhouse.optimizer.model;

import com.linkedin.openhouse.optimizer.db.TableObservationsRow;
import java.time.Instant;
import lombok.Builder;
import lombok.Value;

/**
 * Internal-model representation of an enriched per-table maintenance observation. Published through
 * {@link com.linkedin.openhouse.optimizer.observation.ObservationPublisher} to all configured sinks
 * (e.g. the optimizer DB for 5-minute MDM export, and Kafka for InLogs / Kafka ETL).
 */
@Value
@Builder(toBuilder = true)
public class TableObservationDto {

  String cluster;
  String tableUuid;
  String databaseName;
  String tableName;
  String scope;
  Instant observedAt;
  String metric;
  Double value;
  String unit;
  String jobId;

  /** Convert to the DB-layer JPA entity. */
  public TableObservationsRow toRow() {
    return TableObservationsRow.builder()
        .tableUuid(tableUuid)
        .scope(scope)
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
  public static TableObservationDto fromRow(TableObservationsRow row) {
    if (row == null) {
      return null;
    }
    return TableObservationDto.builder()
        .tableUuid(row.getTableUuid())
        .databaseName(row.getDatabaseName())
        .tableName(row.getTableName())
        .scope(row.getScope())
        .observedAt(row.getObservedAt())
        .metric(row.getMetric())
        .value(row.getValue())
        .unit(row.getUnit())
        .jobId(row.getJobId())
        .build();
  }
}
