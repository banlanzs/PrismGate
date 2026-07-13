-- P2-3: token 字段从 INT(max 2.1B) 扩为 BIGINT，防止 SUM 聚合溢出
ALTER TABLE usage_log
  MODIFY COLUMN prompt_tokens     BIGINT NULL,
  MODIFY COLUMN completion_tokens BIGINT NULL,
  MODIFY COLUMN total_tokens      BIGINT NULL,
  MODIFY COLUMN cache_read_tokens BIGINT NULL,
  MODIFY COLUMN cache_write_tokens BIGINT NULL;
