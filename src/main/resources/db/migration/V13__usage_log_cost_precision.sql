-- 官方模型价格按美元/百万 Token 计算；保留足够精度以记录低价模型的小额请求。
ALTER TABLE usage_log MODIFY COLUMN cost DECIMAL(18,9) NULL;
