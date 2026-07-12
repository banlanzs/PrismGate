-- debug 日志按 created_at 高频清理，避免每分钟清理时扫描整表。
CREATE INDEX idx_debug_log_created_at ON debug_log (created_at);
