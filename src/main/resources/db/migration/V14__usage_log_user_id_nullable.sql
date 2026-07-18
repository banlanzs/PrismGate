-- 测试场/系统来源请求无 token 用户，允许 usage_log.user_id 为空。
ALTER TABLE usage_log MODIFY COLUMN user_id BIGINT NULL;
