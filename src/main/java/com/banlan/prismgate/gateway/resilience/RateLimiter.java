package com.banlan.prismgate.gateway.resilience;

import jakarta.annotation.PostConstruct;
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
 * <p>启动时只用 yml 默认值（不依赖 SettingService，避免单核初始化锁竞争）。
 * 管理员修改设置后由 AdminService 调用 refresh() 热重载。
 */
@Slf4j
@Component
public class RateLimiter {

    private final ReactiveStringRedisTemplate redisTemplate;

    @Value("${ratelimit.max-requests:60}")
    private int ymlUserMax;

    @Value("${ratelimit.window-seconds:60}")
    private int ymlUserWindow;

    @Value("${ratelimit.ip-max-requests:30}")
    private int ymlIpMax;

    @Value("${ratelimit.ip-window-seconds:60}")
    private int ymlIpWindow;

    // 运行时可变值（初始用 yml 默认，refresh() 时从 SettingService 覆盖）
    private volatile boolean userEnabled = true;
    private volatile int userMax = 60;
    private volatile int userWindow = 60;
    private volatile boolean ipEnabled = true;
    private volatile int ipMax = 30;
    private volatile int ipWindow = 60;

    private DefaultRedisScript<Long> script;
    private final AtomicLong memberCounter = new AtomicLong(0);
    private final AtomicLong degradeCount = new AtomicLong(0);

    // 延迟注入，避免启动时依赖 SettingService
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private SettingService settingService;

    public RateLimiter(ReactiveStringRedisTemplate redisTemplate) {
        this.redisTemplate = redisTemplate;
    }

    @PostConstruct
    public void init() {
        script = new DefaultRedisScript<>();
        script.setScriptSource(new ResourceScriptSource(new ClassPathResource("lua/sliding_window.lua")));
        script.setResultType(Long.class);
        // 用 yml 默认值初始化，不调 SettingService
        this.userMax = ymlUserMax;
        this.userWindow = ymlUserWindow;
        this.ipMax = ymlIpMax;
        this.ipWindow = ymlIpWindow;
        log.info("RateLimiter init: user max={}/{}s, IP max={}/{}s (yml defaults)",
                userMax, userWindow, ipMax, ipWindow);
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

    /** 运行时重载全部配置（由 AdminService 在管理员保存设置后触发）. */
    public synchronized void refresh() {
        if (settingService == null) return;
        String ue = settingService.get("rate_limit_user_enabled", "");
        this.userEnabled = ue.isEmpty() || "true".equals(ue);
        this.userMax = settingService.getInt("rate_limit_user_max", ymlUserMax);
        this.userWindow = settingService.getInt("rate_limit_user_window", ymlUserWindow);

        String ie = settingService.get("rate_limit_ip_enabled", "");
        this.ipEnabled = ie.isEmpty() || "true".equals(ie);
        this.ipMax = settingService.getInt("rate_limit_ip_max", ymlIpMax);
        this.ipWindow = settingService.getInt("rate_limit_ip_window", ymlIpWindow);

        log.info("RateLimiter refreshed: user enabled={} max={}/{}s, IP enabled={} max={}/{}s",
                userEnabled, userMax, userWindow, ipEnabled, ipMax, ipWindow);
    }
}
