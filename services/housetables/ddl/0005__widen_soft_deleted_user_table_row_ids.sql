-- This file is an operations record of a schema change applied out of band by the
-- MySQL/DDS team. The service does not execute it.
--
-- The soft-deleted store keeps a copy of a live row, so its key columns must hold every live key.
-- user_table_row has VARCHAR(255) for database_id and table_id, and this table had VARCHAR(128).
-- When housetables.soft-delete.archive-every-delete is on, every table delete writes a copy here,
-- and a delete of a table with a longer id fails. Apply this change before the flag is on.
--
-- Both lengths use the same two length bytes in utf8mb4, so the columns widen in place. The
-- primary key stays under the 3072-byte limit of InnoDB: (255 + 255) * 4 + 8 bytes.
--
-- idx_soft_deleted_user_table_lower_db_table indexes lower(database_id) and lower(table_id). MySQL
-- stores these expressions as hidden virtual columns with the column length at the time of the
-- index build, so a widened column alone still fails a longer id with "Data too long for
-- functional index". The index must be built again. MySQL cannot combine the add or drop of a
-- virtual column with other actions in place, so the change takes four statements. The new index
-- is built before the old one is dropped, so lookups always have an index. As for 0003, MySQL
-- rejects LOCK=NONE for an index on a virtual column: LOCK=SHARED keeps reads available and
-- blocks writes until the build ends. ALGORITHM=INPLACE makes each statement fail instead of
-- falling back to a table copy.

ALTER TABLE soft_deleted_user_table_row
    MODIFY COLUMN database_id VARCHAR (255) NOT NULL,
    MODIFY COLUMN table_id VARCHAR (255) NOT NULL,
    ALGORITHM=INPLACE, LOCK=NONE;

ALTER TABLE soft_deleted_user_table_row
    ADD INDEX idx_soft_deleted_user_table_lower_db_table_255 ((lower(database_id)), (lower(table_id)), deleted_at_ms),
    ALGORITHM=INPLACE, LOCK=SHARED;

ALTER TABLE soft_deleted_user_table_row
    DROP INDEX idx_soft_deleted_user_table_lower_db_table,
    ALGORITHM=INPLACE, LOCK=NONE;

ALTER TABLE soft_deleted_user_table_row
    RENAME INDEX idx_soft_deleted_user_table_lower_db_table_255 TO idx_soft_deleted_user_table_lower_db_table,
    ALGORITHM=INPLACE, LOCK=NONE;
