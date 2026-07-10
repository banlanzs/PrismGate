-- V3: usage_log 增加 UA 和 IP 字段
ALTER TABLE usage_log ADD COLUMN user_agent VARCHAR(512) NULL AFTER status;
ALTER TABLE usage_log ADD COLUMN client_ip VARCHAR(64) NULL AFTER user_agent;
