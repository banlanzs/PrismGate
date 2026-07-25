-- 客户端访问控制由黑名单改为白名单。
-- 旧黑名单与白名单语义相反，不能自动复制，避免升级后误把原“拒绝项”变成“唯一允许项”。
INSERT IGNORE INTO system_setting (setting_key, setting_value) VALUES
  ('ua_allowlist_enabled', 'false'),
  ('ua_allowlist', '');
