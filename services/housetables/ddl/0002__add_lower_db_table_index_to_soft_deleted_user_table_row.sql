-- This file is an operations record of a schema change applied out of band by the
-- MySQL/DDS team. The service does not execute it.
--
-- The change is additive: it adds one secondary index and changes no column. Every query on
-- soft_deleted_user_table_row filters on lower(database_id) and lower(table_id). MySQL cannot
-- use the primary key for a predicate on a function of its columns, so without this index each
-- lookup, purge and restore reads the full table. The functional key parts match the query
-- expressions exactly, as idx_user_table_upper_db_table does for the upper() predicates on
-- user_table_row. deleted_at_ms follows them, so a lookup of one version is an index point read.
--
-- Functional key parts need MySQL 8.0.13 or later. MySQL builds them as hidden virtual columns,
-- and it rejects LOCK=NONE for an index on a virtual column. LOCK=SHARED keeps reads available
-- and blocks writes until the build ends, and the build time grows with the row count. Soft
-- deletes, restores and purges all write this table, so check its size and apply the change when
-- those writes can wait. ALGORITHM=INPLACE makes the statement fail instead of falling back to a
-- table copy.

ALTER TABLE soft_deleted_user_table_row
    ADD INDEX idx_soft_deleted_user_table_lower_db_table ((lower(database_id)), (lower(table_id)), deleted_at_ms),
    ALGORITHM=INPLACE, LOCK=SHARED;
