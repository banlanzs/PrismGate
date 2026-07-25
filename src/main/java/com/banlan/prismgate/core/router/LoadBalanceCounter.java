package com.banlan.prismgate.core.router;

import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * LB 轮询计数：可选 Redis 分布式 INCR，失败降级本地 AtomicInteger。
 * 在 ChannelService 的 boundedElastic 同步路径中调用（允许短超时 block）。
 * Full 模式：Redis 分布式 INCR。Lite 模式（无 Redis Bean）：纯本地 AtomicInteger。
 */
@Slf4j
@Component
public class LoadBalanceCounter {

    private static final Duration REDIS_TIMEOUT = Duration.ofMillis(80);
    private static final String KEY_PREFIX = "lb:counter:";

    private final ReactiveStringRedisTemplate redisTemplate;
    private final boolean distributed;
    private final ConcurrentHashMap<String, AtomicInteger> local = new ConcurrentHashMap<>();
    private final AtomicLong degradeCount = new AtomicLong(0);

    /**
     * Full 模式构造（Redis Bean 存在时）。Lite 模式（无 Redis Bean）时
     * redisTemplate 为 null，自动退化本地。
     */
    public LoadBalanceCounter(
            @Autowired(required = false) ReactiveStringRedisTemplate redisTemplate,
            @Value("${gateway.load-balance.distributed:true}") boolean distributed) {
        this.redisTemplate = redisTemplate;
        this.distributed = redisTemplate != null ? distributed : false;
    }

    /** 返回单调递增序号（从 0 起可用于 floorMod）。 */
    public long next(String groupKey) {
        if (groupKey == null) groupKey = "_";
        if (distributed && redisTemplate != null) {
            try {
                Long v = redisTemplate.opsForValue()
                        .increment(KEY_PREFIX + groupKey)
                        .block(REDIS_TIMEOUT);
                if (v != null) {
                    return v - 1;
                }
            } catch (Exception e) {
                long n = degradeCount.incrementAndGet();
                if (n == 1L) {
                    log.error("LB counter degraded to local (REDIS): {}", e.toString());
                } else if (n % 100 == 0) {
                    log.warn("LB counter local degrade #{}", n);
                }
            }
        }
        return local.computeIfAbsent(groupKey, k -> new AtomicInteger(0)).getAndIncrement();
    }
}
