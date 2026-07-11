-- V6: 日志系统升级 — 扩展 usage_log 字段 + 新建 debug_log 表
-- 参照 reference/ccLoad 的日志体系：补 status_code / message / is_streaming / first_byte_ms / api_key_hash / log_source / cost_multiplier，
-- 并新增 debug_log 表 1:1 关联 usage_log，存储原始上游请求/响应（用于故障诊断）。

ALTER TABLE usage_log ADD COLUMN status_code INT NULL AFTER channel_id;
ALTER TABLE usage_log ADD COLUMN message VARCHAR(1024) NULL AFTER status;
ALTER TABLE usage_log ADD COLUMN is_streaming TINYINT NULL AFTER latency_ms;
ALTER TABLE usage_log ADD COLUMN first_byte_ms INT NULL AFTER is_streaming;
ALTER TABLE usage_log ADD COLUMN api_key_hash VARCHAR(64) NULL;
ALTER TABLE usage_log ADD COLUMN log_source VARCHAR(16) NULL DEFAULT 'proxy';
ALTER TABLE usage_log ADD COLUMN cost_multiplier DECIMAL(6,4) NULL DEFAULT 1.0000;

CREATE TABLE IF NOT EXISTS debug_log (
  id             BIGINT       PRIMARY KEY AUTO_INCREMENT,
  usage_log_id   BIGINT       NOT NULL,
  created_at     DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP,
  req_method     VARCHAR(8),
  req_url        VARCHAR(512),
  req_headers    TEXT,
  req_body       MEDIUMBLOB,
  resp_status    INT,
  resp_headers   TEXT,
  resp_body      MEDIUMBLOB,
  UNIQUE KEY uk_usage_log_id (usage_log_id),
  FOREIGN KEY (usage_log_id) REFERENCES usage_log(id) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='原始上游请求/响应 (1:1 关联 usage_log) — 仅在调试采集开启时写入';
