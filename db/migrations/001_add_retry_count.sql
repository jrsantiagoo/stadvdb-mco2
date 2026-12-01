-- Migration 001: Add retry_count column to replication_log on existing nodes.
-- Safe to run on Node 1, Node 2, and Node 3 without dropping existing data.
USE mco2_db;

SET @col_exists := (
  SELECT COUNT(*)
  FROM information_schema.COLUMNS
  WHERE TABLE_SCHEMA = DATABASE()
    AND TABLE_NAME = 'replication_log'
    AND COLUMN_NAME = 'retry_count'
);

SET @ddl := IF(
  @col_exists = 0,
  'ALTER TABLE replication_log ADD COLUMN retry_count INT NOT NULL DEFAULT 0 AFTER status',
  'SELECT ''retry_count already exists'' AS info'
);

PREPARE stmt FROM @ddl;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;
