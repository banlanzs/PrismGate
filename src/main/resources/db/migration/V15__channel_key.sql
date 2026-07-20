-- ============================================================
-- V15: 多 Key 池 — channel_key 表 + 旧 channel.api_key backfill
-- ============================================================
--
-- 背景: channel.api_key 单字段存储, 无法 per-key 熔断/调度.
--       W11 起拆分为 channel_key 子表, 1:N 外键.
--
-- 兼容性:
--   - channel.api_key 改为允许 NULL, 保留运行时 fallback 路径
--   - backfill 把已有非空 api_key 灌进 channel_key (key_index=0, status=1)
--   - usage_log.channel_key_id 记录具体 key (NULL 表示走 fallback)
--
-- ============================================================

CREATE TABLE channel_key (
  id                   BIGINT       PRIMARY KEY AUTO_INCREMENT,
  channel_id           BIGINT       NOT NULL,
  key_value            VARCHAR(256) NOT NULL,
  key_index            INT          NOT NULL,
  status               TINYINT      NOT NULL DEFAULT 1,
  fail_count           INT          NOT NULL DEFAULT 0,
  open_count           INT          NOT NULL DEFAULT 0,
  cooldown_until       BIGINT       NULL,
  cooldown_duration_ms BIGINT       NULL,
  last_failure_at      DATETIME     NULL,
  last_check_time      DATETIME     NULL,
  created_at           DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP,
  updated_at           DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  UNIQUE KEY uk_channel_keyindex (channel_id, key_index),
  KEY idx_channel_status (channel_id, status),
  CONSTRAINT fk_channel_key_channel FOREIGN KEY (channel_id) REFERENCES channel(id) ON DELETE CASCADE,
  CONSTRAINT chk_channel_key_status CHECK (status IN (-1,0,1,2))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='渠道多 Key 表（per-key circuit breaker，1:N 外键 → channel）';

-- backfill: 把已有渠道的单 api_key 灌进 channel_key 表
INSERT INTO channel_key (channel_id, key_value, key_index, status, created_at)
SELECT id, api_key, 0, 1, NOW()
  FROM channel
 WHERE api_key IS NOT NULL AND api_key <> '';

-- 兼容: channel.api_key 改为允许 NULL, 保留作运行时 fallback
ALTER TABLE channel MODIFY COLUMN api_key VARCHAR(256) NULL
    COMMENT '已废弃: 多 key 渠道用 channel_key 表；保留字段用于运行时 fallback';

-- 计费/审计: usage_log 记录具体 keyId
ALTER TABLE usage_log ADD COLUMN channel_key_id BIGINT NULL AFTER channel_id;
CREATE INDEX idx_usage_log_channel_key ON usage_log(channel_key_id);