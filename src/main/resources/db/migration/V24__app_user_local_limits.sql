-- 令牌级限流与客户端访问控制（幂等）。
-- 语义：系统设置里对应维度的开关关闭时，才读这里的令牌级配置；开关打开时全局参数生效、本表列被忽略。
-- 全部 NOT NULL DEFAULT，避免 MyBatis-Plus updateById 跳过 null 字段导致「取消勾选保存不生效」。
-- 命名刻意避开 V23 清理掉的 tenant_* / end_user_* 孤儿列，不复用那批废弃语义。
-- MySQL 8 无 ADD COLUMN IF EXISTS：用候选列表 LEFT JOIN information_schema 找出缺失列，
-- 拼成一次 ALTER 执行（不引入 DELIMITER，避免 Flyway 解析问题）。

SET SESSION group_concat_max_len = 8192;

SET @cols := (
    SELECT GROUP_CONCAT(CONCAT('ADD COLUMN ', c.name, ' ', c.ddl) SEPARATOR ', ')
    FROM (
                  SELECT 'rate_user_enabled'    AS name, 'TINYINT NOT NULL DEFAULT 0'      AS ddl
        UNION ALL SELECT 'rate_user_max',             'INT NOT NULL DEFAULT 60'
        UNION ALL SELECT 'rate_user_window',          'INT NOT NULL DEFAULT 60'
        UNION ALL SELECT 'rate_ip_enabled',           'TINYINT NOT NULL DEFAULT 0'
        UNION ALL SELECT 'rate_ip_max',               'INT NOT NULL DEFAULT 30'
        UNION ALL SELECT 'rate_ip_window',            'INT NOT NULL DEFAULT 60'
        UNION ALL SELECT 'concurrency_enabled',       'TINYINT NOT NULL DEFAULT 0'
        UNION ALL SELECT 'concurrency_max',           'INT NOT NULL DEFAULT 5'
        UNION ALL SELECT 'ua_allowlist_enabled',      'TINYINT NOT NULL DEFAULT 0'
        UNION ALL SELECT 'ua_allowlist',              'VARCHAR(1024) NOT NULL DEFAULT '''''
    ) c
    LEFT JOIN information_schema.COLUMNS ic
           ON ic.TABLE_SCHEMA = DATABASE()
          AND ic.TABLE_NAME = 'app_user'
          AND ic.COLUMN_NAME = c.name
    WHERE ic.COLUMN_NAME IS NULL
);

SET @sql := IF(@cols IS NULL, 'DO 0', CONCAT('ALTER TABLE app_user ', @cols));
PREPARE stmt FROM @sql;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;
