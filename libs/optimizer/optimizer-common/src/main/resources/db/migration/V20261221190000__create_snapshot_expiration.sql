-- Latest snapshot expiration assessment per table: whether it has removable snapshots, branches or
-- tags now (expirable_since) and when the next becomes removable if the table does not change
-- (next_due_at). One row per table, replaced only by an assessment of the same or newer metadata.
-- The two indexes serve the scheduler's queries for due and soon-due tables.
CREATE TABLE snapshot_expiration (
  table_uuid           VARCHAR(36)   NOT NULL,
  database_name        VARCHAR(128)  NOT NULL,
  table_name           VARCHAR(128)  NOT NULL,
  metadata_updated_at  TIMESTAMP(6)  NOT NULL,
  assessed_at          TIMESTAMP(6)  NOT NULL,
  expirable_since      TIMESTAMP(6)  NULL,
  next_due_at          TIMESTAMP(6)  NULL,
  retained_deletes     BIT(1)        NOT NULL,
  PRIMARY KEY (table_uuid),
  INDEX idx_se_expirable_since (expirable_since),
  INDEX idx_se_next_due_at (next_due_at)
);
