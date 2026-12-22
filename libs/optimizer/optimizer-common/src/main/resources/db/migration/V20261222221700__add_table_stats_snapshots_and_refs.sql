-- Every snapshot the table's metadata retains and every branch and tag, as JSON, overwritten on each
-- stats upsert. Analyzers read them from the table's stats. snapshots is MEDIUMTEXT because a table
-- can retain more snapshots than fit in TEXT's 64 KB. Existing rows read both as empty lists until
-- the table's next commit is published.
ALTER TABLE table_stats ADD COLUMN snapshots MEDIUMTEXT NULL, ADD COLUMN refs TEXT NULL;
