-- 日志列表 / 时间 range 过滤（ORDER BY created_at DESC）加速
CREATE INDEX idx_usage_log_created_at ON usage_log (created_at);
