-- 清理 V20/V21 遗留的孤儿列。
-- 这两个迁移文件从未提交进仓库，只在本地跑过，导致 Flyway 校验失败（已用 repair 清除历史记录），
-- 但它们建的列仍留在库里。这批列属于一个已废弃的「多租户 / 终端用户限流」实验：
-- 代码中零引用，且线上数据全部为 NULL，删除不丢任何信息。
ALTER TABLE usage_log DROP INDEX idx_usage_log_end_user;
ALTER TABLE usage_log DROP COLUMN end_user_id;

ALTER TABLE app_user
  DROP COLUMN tenant_limit_enabled,
  DROP COLUMN tenant_max_rpm,
  DROP COLUMN tenant_max_concurrency,
  DROP COLUMN end_user_rpm_enabled,
  DROP COLUMN end_user_max_rpm,
  DROP COLUMN end_user_concurrency_enabled,
  DROP COLUMN end_user_max_concurrency;
