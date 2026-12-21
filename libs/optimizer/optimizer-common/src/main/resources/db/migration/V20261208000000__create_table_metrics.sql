-- Latest-state snapshot of per-table observations (one row per (table_uuid, source, metric),
-- overwritten in place on each new observation). Historical time-series lives in Kafka / InLogs /
-- ETL and MDM rather than in this table so fleet-wide exporter queries stay O(tables).
CREATE TABLE table_metrics (
  table_uuid     VARCHAR(36)   NOT NULL,
  source         VARCHAR(50)   NOT NULL,
  metric         VARCHAR(64)   NOT NULL,
  database_name  VARCHAR(128)  NOT NULL,
  table_name     VARCHAR(128)  NOT NULL,
  value          DOUBLE,
  unit           VARCHAR(16)   NOT NULL,
  observed_at    TIMESTAMP(6)  NOT NULL,
  job_id         VARCHAR(255),
  PRIMARY KEY (table_uuid, source, metric),
  -- Covering index for the 5-minute MDM exporter GROUP BY (source, metric) and scheduler ranking.
  INDEX idx_table_metrics_export (source, metric, observed_at, value)
);
