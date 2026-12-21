CREATE TABLE replication_policy_revision (
  table_uuid VARCHAR(36) NOT NULL PRIMARY KEY,
  revision BIGINT NOT NULL
);

ALTER TABLE table_operations
  ADD COLUMN replication_destination VARCHAR(128),
  ADD COLUMN replication_interval VARCHAR(64),
  ADD COLUMN replication_owner VARCHAR(512);
