-- 全局熔断开关：true=写 OPEN + 选路排除 -1；false=双关（不写 OPEN，选路放行 -1/2，仍排除 status=0）
INSERT IGNORE INTO system_setting (setting_key, setting_value) VALUES
  ('circuit_breaker_enabled', 'true');
