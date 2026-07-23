package com.banlan.prismgate.gateway.resilience;

import jakarta.annotation.PostConstruct;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.scripting.support.ResourceScriptSource;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

import java.util.List;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 用户级限流 (Redis + Lua 滑动窗口).
 * ZSET 按时间戳清过期 + ZADD 当前 + ZCARD 判断, 三步原子 (Lua).
 *
 * 为什么用 Lua: 清过期+加当前+计数三步必须原子, 否则并发下计数不准.
 * 为什么滑动窗口: 比固定窗口更精确 (无边界突刺), 比令牌桶省内存 (不需桶状态).
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class RateLimiter {

    private final ReactiveStringRedisTemplate redisTemplate;

    @Value("${ratelimit.max-requests:60}")
    private int maxRequests;

    @Value("${ratelimit.window-seconds:60}")
    private int windowSeconds;

    @Value("${ratelimit.ip-max-requests:30}")
    private int ipMaxRequests;

    @Value("${ratelimit.ip-window-seconds:60}")
    private int ipWindowSeconds;

    private DefaultRedisScript<Long> script;
    private final AtomicLong memberCounter = new AtomicLong(0);
    /** Redis 降级放行累计次数 (P1-4: 监控告警用, 首次抬到 ERROR)。 */
    private final AtomicLong degradeCount = new AtomicLong(0);

    @PostConstruct
    public void init() {
        script = new DefaultRedisScript<>();
        script.setScriptSource(new ResourceScriptSource(new ClassPathResource("lua/sliding_window.lua")));
        script.setResultType(Long.class);
        log.info("RateLimiter init: user max={}/{}s, IP max={}/{}s",
                maxRequests, windowSeconds, ipMaxRequests, ipWindowSeconds);
    }

    /** 检查 userId 是否允许通过. 返回 true=允许, false=超限. */
    public Mono<Boolean> allow(Long userId) {
        if (userId == null) {
            return Mono.just(true);  // 未鉴权的不限 (AuthFilter 已拦截)
        }
        String key = "rate_limit:" + userId;
        long now = System.currentTimeMillis();
        long windowMs = windowSeconds * 1000L;
        // member 唯一: now + 随机数 + 计数器, 防同毫秒请求 ZADD 覆盖
        String member = now + ":" + ThreadLocalRandom.current().nextInt(10000) + ":" + memberCounter.incrementAndGet();
        List<String> keys = List.of(key);
        List<String> args = List.of(String.valueOf(now), String.valueOf(windowMs), String.valueOf(maxRequests), member);
        return redisTemplate.execute(script, keys, args)
                .next()
                .map(result -> result != null && result == 1L)
                .defaultIfEmpty(true)  // Redis 异常时放行 (降级, 不阻断业务)
                .onErrorResume(e -> {
                    // P1-4: 首次降级抬到 ERROR (触发告警), 后续走 warn 降噪
                    long count = degradeCount.incrementAndGet();
                    if (count == 1L) {
                        log.error("rate limit degraded (REDIS DOWN): {}", e.toString());
                    } else {
                        log.warn("rate limit degrade #{}: {}", count, e.getMessage());
                    }
                    return Mono.just(true);
                });
    }

    /** 按来源 IP 限流 — 多人共享同一 token 时各自独立限制. */
    public Mono<Boolean> allowIp(String clientIp) {
        if (clientIp == null || clientIp.isBlank()) {
            return Mono.just(true);
        }
        String key = "rate_limit:ip:" + clientIp.trim();
        long now = System.currentTimeMillis();
        long windowMs = ipWindowSeconds * 1000L;
        String member = now + ":" + ThreadLocalRandom.current().nextInt(10000) + ":" + memberCounter.incrementAndGet();
        List<String> keys = List.of(key);
        List<String> args = List.of(String.valueOf(now), String.valueOf(windowMs),
                String.valueOf(ipMaxRequests), member);
        return redisTemplate.execute(script, keys, args)
                .next()
                .map(result -> result != null && result == 1L)
                .defaultIfEmpty(true)
                .onErrorResume(e -> {
                    long count = degradeCount.incrementAndGet();
                    if (count == 1L) {
                        log.error("IP rate limit degraded (REDIS DOWN): {}", e.toString());
                    } else {
                        log.warn("IP rate limit degrade #{}: {}", count, e.getMessage());
                    }
                    return Mono.just(true);
                });
    }
}
