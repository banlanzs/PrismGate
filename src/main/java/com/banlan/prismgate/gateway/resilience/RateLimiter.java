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
 * 用户级 + IP 级限流 (Redis + Lua 滑动窗口).
 * ZSET 按时间戳清过期 + ZADD 当前 + ZCARD 判断, 三步原子 (Lua).
 *
 * <p>优先级：SettingService 运行时值 > application.yml 默认值。
 * 禁用时放行所有请求; Redis 异常时降级放行。
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class RateLimiter {

    private final ReactiveStringRedisTemplate redisTemplate;
    private final SettingService settingService;

    @Value("${ratelimit.max-requests:60}")
    private int ymlUserMax;

    @Value("${ratelimit.window-seconds:60}")
    private int ymlUserWindow;

    @Value("${ratelimit.ip-max-requests:30}")
    private int ymlIpMax;

    @Value("${ratelimit.ip-window-seconds:60}")
    private int ymlIpWindow;

    private volatile boolean userEnabled;
    private volatile int userMax;
    private volatile int userWindow;
    private volatile boolean ipEnabled;
    private volatile int ipMax;
    private volatile int ipWindow;

    private DefaultRedisScript<Long> script;
    private final AtomicLong memberCounter = new AtomicLong(0);
    /** Redis 降级放行累计次数 (监控告警用, 首次抬到 ERROR)。 */
    private final AtomicLong degradeCount = new AtomicLong(0);

    @PostConstruct
    public void init() {
        script = new DefaultRedisScript<>();
        script.setScriptSource(new ResourceScriptSource(new ClassPathResource("lua/sliding_window.lua")));
        script.setResultType(Long.class);
        reload();
        log.info("RateLimiter init: user enabled={} {}max={}/{}s, IP enabled={} {}max={}/{}s",
                userEnabled, "rate_limit_user_", userMax, userWindow,
                ipEnabled, "rate_limit_ip_", ipMax, ipWindow);
    }

    /** 检查 userId 是否允许通过 (用户 RPM). 禁用时放行. */
    public Mono<Boolean> allow(Long userId) {
        if (userId == null || !userEnabled) return Mono.just(true);
        return checkRate("rate_limit:" + userId, userMax, userWindow);
    }

    /** 按来源 IP 限流. 禁用时放行. */
    public Mono<Boolean> allowIp(String clientIp) {
        if (clientIp == null || clientIp.isBlank() || !ipEnabled) return Mono.just(true);
        return checkRate("rate_limit:ip:" + clientIp.trim(), ipMax, ipWindow);
    }

    private Mono<Boolean> checkRate(String key, int max, int windowSec) {
        long now = System.currentTimeMillis();
        long windowMs = windowSec * 1000L;
        String member = now + ":" + ThreadLocalRandom.current().nextInt(10000) + ":" + memberCounter.incrementAndGet();
        List<String> keys = List.of(key);
        List<String> args = List.of(String.valueOf(now), String.valueOf(windowMs),
                String.valueOf(max), member);
        return redisTemplate.execute(script, keys, args)
                .next()
                .map(result -> result != null && result == 1L)
                .defaultIfEmpty(true)
                .onErrorResume(e -> {
                    long count = degradeCount.incrementAndGet();
                    if (count == 1L) {
                        log.error("rate limit degraded (REDIS DOWN): {}", e.toString());
                    } else {
                        log.warn("rate limit degrade #{}: {}", count, e.getMessage());
                    }
                    return Mono.just(true);
                });
    }

    /** 运行时重载全部配置（由 setting 变更触发）. */
    public synchronized void refresh() {
        reload();
        log.info("RateLimiter refreshed: user enabled={} max={}/{}s, IP enabled={} max={}/{}s",
                userEnabled, userMax, userWindow, ipEnabled, ipMax, ipWindow);
    }

    private void reload() {
        String ue = settingService.get("rate_limit_user_enabled", "");
        userEnabled = ue.isEmpty() || "true".equals(ue);
        userMax = settingService.getInt("rate_limit_user_max", ymlUserMax);
        userWindow = settingService.getInt("rate_limit_user_window", ymlUserWindow);

        String ie = settingService.get("rate_limit_ip_enabled", "");
        ipEnabled = ie.isEmpty() || "true".equals(ie);
        ipMax = settingService.getInt("rate_limit_ip_max", ymlIpMax);
        ipWindow = settingService.getInt("rate_limit_ip_window", ymlIpWindow);
    }
}
