-- This file is an operations record of a schema change applied out of band by the
-- MySQL/DDS team. The service does not execute it.
--
-- The change is additive: it adds one secondary index and changes no column. The list of
-- expired soft-deleted versions filters on purge_after_ms and orders by purge_after_ms and
-- the primary key. InnoDB appends the primary key to each secondary index, so this index
-- serves that order without a sort.
--
-- ALGORITHM=INPLACE, LOCK=NONE keeps reads and writes available during the build. If the
-- server cannot honor them, the statement fails instead of falling back to a table copy.

ALTER TABLE soft_deleted_user_table_row
    ADD INDEX idx_soft_deleted_user_table_purge_after_ms (purge_after_ms),
    ALGORITHM=INPLACE, LOCK=NONE;
