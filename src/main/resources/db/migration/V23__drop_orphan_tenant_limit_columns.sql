-- 清理 V20/V21 遗留的孤儿列（幂等）。
-- V20/V21 从未提交进仓库，只在本地跑过；它们建的列/索引只存在于跑过这两个迁移的库里。
-- 本迁移最初写成无条件 DROP，在干净库（服务器 / 新部署 / CI）上必然报「列不存在」而失败，
-- 在 flyway_schema_history 留下 success=0 记录并导致启动崩溃循环。改为按 information_schema
-- 判存在再执行，任何库状态下都能跑通。
-- 这批对象属于已废弃的「多租户 / 终端用户限流」实验：代码零引用、数据全为 NULL，删除不丢信息。
-- MySQL 8 不支持 DROP COLUMN IF EXISTS，故用动态 SQL（不引入 DELIMITER，避免 Flyway 解析问题）。

-- 1) usage_log.idx_usage_log_end_user
SET @sql := IF(
    (SELECT COUNT(*) FROM information_schema.STATISTICS
     WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'usage_log'
       AND INDEX_NAME = 'idx_usage_log_end_user') > 0,
    'ALTER TABLE usage_log DROP INDEX idx_usage_log_end_user',
    'DO 0');
PREPARE stmt FROM @sql;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

-- 2) usage_log.end_user_id
SET @sql := IF(
    (SELECT COUNT(*) FROM information_schema.COLUMNS
     WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'usage_log'
       AND COLUMN_NAME = 'end_user_id') > 0,
    'ALTER TABLE usage_log DROP COLUMN end_user_id',
    'DO 0');
PREPARE stmt FROM @sql;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

-- 3) app_user 的 7 个孤儿列：存在几个删几个，合并成一次 ALTER
SET @cols := (SELECT GROUP_CONCAT(CONCAT('DROP COLUMN ', COLUMN_NAME))
              FROM information_schema.COLUMNS
              WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'app_user'
                AND COLUMN_NAME IN ('tenant_limit_enabled',
                                    'tenant_max_rpm',
                                    'tenant_max_concurrency',
                                    'end_user_rpm_enabled',
                                    'end_user_max_rpm',
                                    'end_user_concurrency_enabled',
                                    'end_user_max_concurrency'));
SET @sql := IF(@cols IS NULL, 'DO 0', CONCAT('ALTER TABLE app_user ', @cols));
PREPARE stmt FROM @sql;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;
