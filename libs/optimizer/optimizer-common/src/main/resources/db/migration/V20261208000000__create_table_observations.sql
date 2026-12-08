-- Latest-state snapshot of per-table observations (one row per (table_uuid, scope, metric),
-- overwritten in place on each new observation). Historical time-series lives in Kafka / InLogs /
-- ETL and MDM rather than in this table so fleet-wide exporter queries stay O(tables).
CREATE TABLE table_observations (
  table_uuid     VARCHAR(36)   NOT NULL,
  scope          VARCHAR(50)   NOT NULL,
  metric         VARCHAR(64)   NOT NULL,
  database_name  VARCHAR(128)  NOT NULL,
  table_name     VARCHAR(128)  NOT NULL,
  value          DOUBLE,
  unit           VARCHAR(16)   NOT NULL,
  observed_at    TIMESTAMP(6)  NOT NULL,
  job_id         VARCHAR(255),
  PRIMARY KEY (metric, scope, table_uuid),
  -- Supports per-table lookups and deleteByTableUuid on table drop without scanning the full table.
  INDEX idx_table_observations_table_uuid (table_uuid),
  -- Covering index for the 5-minute MDM exporter GROUP BY (scope, metric) and scheduler ranking.
  INDEX idx_table_observations_export (scope, metric, observed_at, value)
);
