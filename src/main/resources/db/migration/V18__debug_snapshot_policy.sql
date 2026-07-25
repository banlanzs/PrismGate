-- Debug 全量采集与失败快照采样分离，默认保持原有隐私与详情语义。
-- debug_log_enabled=true 时仍记录每次请求；失败采样默认关闭，按需在设置页开启。
INSERT IGNORE INTO system_setting (setting_key, setting_value) VALUES
  ('debug_log_body_limit_kb', '512'),
  ('debug_failure_sample_percent', '0'),
  ('debug_failure_body_limit_kb', '64');
