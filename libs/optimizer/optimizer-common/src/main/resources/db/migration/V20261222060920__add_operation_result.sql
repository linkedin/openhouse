ALTER TABLE table_operations
  ADD COLUMN outcome VARCHAR(20),
  ADD COLUMN completed_at TIMESTAMP(6),
  ADD COLUMN failure_reason VARCHAR(1024);
