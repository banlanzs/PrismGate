-- V11: 代理设置 — 系统设置页可配置上游请求代理（none / system / custom）
-- 默认 system：读取 HTTPS_PROXY/HTTP_PROXY 环境变量（兼容旧 WebClientConfig 行为），无环境变量则直连。
-- 用 INSERT IGNORE 避免覆盖用户已有的同名设置。
INSERT IGNORE INTO system_setting (setting_key, setting_value) VALUES
  ('proxy_mode', 'system'),
  ('proxy_url', '');
