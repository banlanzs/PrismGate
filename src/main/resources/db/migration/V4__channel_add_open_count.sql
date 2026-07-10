-- V4: channel 表增加 open_count 字段 (用于熔断指数退避)
ALTER TABLE channel ADD COLUMN open_count INT NOT NULL DEFAULT 0 AFTER fail_count;

-- 重置所有渠道的 fail_count 和 open_count, 避免升级时脏数据影响
UPDATE channel SET fail_count = 0, open_count = 0 WHERE fail_count IS NULL OR open_count IS NULL;
