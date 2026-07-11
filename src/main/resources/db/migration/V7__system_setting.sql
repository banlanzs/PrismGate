-- V7: 系统设置表 — 运行时可配置的 key-value 设置（对标 ccLoad system_settings）
-- 用途：前端设置页开关 debug 采集、调整保留时长等，无需重启。
CREATE TABLE system_setting (
  setting_key   VARCHAR(64)  PRIMARY KEY,
  setting_value VARCHAR(256),
  updated_at    DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

INSERT INTO system_setting (setting_key, setting_value) VALUES
  ('debug_log_enabled', 'false'),
  ('debug_log_retention_minutes', '30');
