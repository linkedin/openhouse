CREATE TABLE table_observations (
  table_uuid     VARCHAR(36)   NOT NULL,
  operation_type VARCHAR(50)   NOT NULL,
  metric         VARCHAR(64)   NOT NULL,
  database_name  VARCHAR(128)  NOT NULL,
  table_name     VARCHAR(128)  NOT NULL,
  value          DOUBLE,
  unit           VARCHAR(16)   NOT NULL,
  observed_at    TIMESTAMP(6)  NOT NULL,
  job_id         VARCHAR(255),
  PRIMARY KEY (metric, operation_type, table_uuid),
  -- Supports deleteByTableUuid on table drop without scanning the full table.
  INDEX idx_tobs_table_uuid (table_uuid),
  -- Covering index for the 5-minute MDM exporter GROUP BY (operation_type, metric).
  INDEX idx_tobs_export (operation_type, metric, observed_at, value)
);
