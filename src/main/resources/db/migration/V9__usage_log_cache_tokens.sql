ALTER TABLE usage_log
  ADD COLUMN cache_read_tokens INT NULL AFTER total_tokens,
  ADD COLUMN cache_write_tokens INT NULL AFTER cache_read_tokens;
