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
  OperationTypeDto operationType;
  Instant observedAt;
  String metric;
  Double value;
  ObservationUnitDto unit;
  String jobId;

  /** Convert to the DB-layer JPA entity. */
  public TableObservationsRow toRow() {
    return TableObservationsRow.builder()
        .tableUuid(tableUuid)
        .operationType(operationType != null ? operationType.toDb() : null)
        .metric(metric)
        .databaseName(databaseName)
        .tableName(tableName)
        .value(value)
        .unit(unit != null ? unit.toDb() : null)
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
        .operationType(OperationTypeDto.fromDb(row.getOperationType()))
        .observedAt(row.getObservedAt())
        .metric(row.getMetric())
        .value(row.getValue())
        .unit(ObservationUnitDto.fromDb(row.getUnit()))
        .jobId(row.getJobId())
        .build();
  }
}
