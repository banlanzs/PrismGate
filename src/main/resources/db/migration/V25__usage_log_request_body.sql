-- V25: Add request_body column to usage_log so failed requests can be diagnosed
-- without enabling debug_log capture. Truncated to 64 KB by application code.
-- Idempotent: safe on clean, fully-migrated, and partially-migrated databases.

SET SESSION group_concat_max_len = 8192;

SET @cols := (
    SELECT GROUP_CONCAT(CONCAT('ADD COLUMN ', c.name, ' ', c.ddl) SEPARATOR ', ')
    FROM (
        SELECT 'request_body' AS name, 'MEDIUMTEXT' AS ddl
    ) c
    LEFT JOIN information_schema.COLUMNS ic
        ON ic.TABLE_SCHEMA = DATABASE()
        AND ic.TABLE_NAME = 'usage_log'
        AND ic.COLUMN_NAME = c.name
    WHERE ic.COLUMN_NAME IS NULL
);

SET @sql := IF(@cols IS NULL, 'DO 0', CONCAT('ALTER TABLE usage_log ', @cols));
PREPARE stmt FROM @sql;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;
