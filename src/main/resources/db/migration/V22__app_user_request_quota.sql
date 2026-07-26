-- 令牌请求次数额度：与 token 配额独立，任一维度耗尽即拒绝请求
ALTER TABLE app_user
  ADD COLUMN quota_requests BIGINT NOT NULL DEFAULT 0,
  ADD COLUMN used_requests BIGINT NOT NULL DEFAULT 0;
