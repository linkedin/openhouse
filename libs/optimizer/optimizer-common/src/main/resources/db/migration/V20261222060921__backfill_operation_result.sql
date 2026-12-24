-- A retry has its own operation id. Never copy another attempt's result onto it.
UPDATE table_operations op
JOIN table_operations_history h ON h.id = op.id AND h.table_uuid = op.table_uuid
  AND h.operation_type = op.operation_type
SET op.outcome = h.status, op.completed_at = h.completed_at, op.failure_reason = h.failure_reason
WHERE op.outcome IS NULL;
