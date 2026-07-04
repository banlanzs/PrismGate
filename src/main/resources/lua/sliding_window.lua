-- 滑动窗口限流 (原子操作)
-- KEYS[1] = rate_limit:{userId}
-- ARGV[1] = now (epoch ms)
-- ARGV[2] = window (ms)
-- ARGV[3] = max requests
-- ARGV[4] = member id (唯一, 用 now 防重复)
local key = KEYS[1]
local now = tonumber(ARGV[1])
local window = tonumber(ARGV[2])
local max = tonumber(ARGV[3])
local member = ARGV[4]

-- 清除窗口外的旧请求
redis.call('ZREMRANGEBYSCORE', key, 0, now - window)
-- 加入当前请求
redis.call('ZADD', key, now, member)
-- 设置过期 (避免冷 key 永驻)
redis.call('PEXPIRE', key, window)
-- 统计窗口内请求数
local count = redis.call('ZCARD', key)
if count > max then
    return 0
else
    return 1
end
