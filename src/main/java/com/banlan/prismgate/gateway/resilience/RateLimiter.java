package com.banlan.prismgate.gateway.resilience;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import jakarta.annotation.PostConstruct;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.scripting.support.ResourceScriptSource;
import org.springframework.context.annotation.DependsOn;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.Deque;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 用户级 + IP 级限流。
 * Full 模式：Redis + Lua 滑动窗口（分布式）。
 * Lite 模式（无 Redis）：Caffeine 本地滑动窗口（单实例语义）。
 *
 * <p>启动时先用 yml 默认值，再通过 {@link #refresh()} 从 DB 加载已保存的管理员设置。
 * 管理员修改设置后由 AdminService 调用 refresh() 热重载。
 */
@Slf4j
@Component
@DependsOn("settingService")
public class RateLimiter {

    /** Full 模式（有 Redis）使用；Lite 模式下为 null。 */
    private final ReactiveStringRedisTemplate redisTemplate;

    /** Lite 模式本地窗口：key → 时间戳队列。 */
    private final Cache<String, Deque<Long>> localWindows;
    private final boolean liteMode;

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

    // 全局开关关闭时改读令牌级策略
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private TokenPolicyService tokenPolicyService;

    /**
     * Lite 模式构造：无 Redis，纯本地 Caffeine 限流。
     */
    public RateLimiter() {
        this.redisTemplate = null;
        this.liteMode = true;
        this.localWindows = Caffeine.newBuilder()
                .expireAfterAccess(Duration.ofMinutes(10))
                .maximumSize(50_000)
                .build();
    }

    /**
     * Full 模式构造：Redis + Lua 分布式滑动窗口，本地窗口仅降级备用。
     */
    public RateLimiter(ReactiveStringRedisTemplate redisTemplate) {
        this.redisTemplate = redisTemplate;
        this.liteMode = false;
        this.localWindows = Caffeine.newBuilder()
                .expireAfterAccess(Duration.ofMinutes(10))
                .maximumSize(50_000)
                .build();
    }

    @PostConstruct
    public void init() {
        if (!liteMode) {
            script = new DefaultRedisScript<>();
            script.setScriptSource(new ResourceScriptSource(new ClassPathResource("lua/sliding_window.lua")));
            script.setResultType(Long.class);
        }
        // 先用 yml 默认值兜底
        this.userMax = ymlUserMax;
        this.userWindow = ymlUserWindow;
        this.ipMax = ymlIpMax;
        this.ipWindow = ymlIpWindow;
        // 然后从 DB 覆盖已保存的管理员设置（init 阶段的 refresh 是安全的：
        // SettingService 实现了 @PostConstruct load()，同一次 Spring 启动中数据已就绪）
        refresh();
        log.info("RateLimiter init ({}): user enabled={} max={}/{}s, IP enabled={} max={}/{}s",
                liteMode ? "lite" : "full", userEnabled, userMax, userWindow, ipEnabled, ipMax, ipWindow);
    }

    /**
     * 用户 RPM。全局开关开启时按全局参数限流；关闭时改用该令牌自己的配置（未配置则放行）。
     * 两种模式用不同 key 前缀，避免切换配置后沿用上一模式的窗口计数。
     */
    public Mono<Boolean> allow(Long userId) {
        if (userId == null) return Mono.just(true);
        if (userEnabled) {
            return checkRate("rate_limit:" + userId, userMax, userWindow);
        }
        TokenPolicyService.TokenPolicy policy = policyOf(userId);
        if (!policy.userRateEnabled()) return Mono.just(true);
        return checkRate("rate_limit:tok:" + userId, policy.userRateMax(), policy.userRateWindow());
    }

    /**
     * IP RPM。全局开关开启时按来源 IP 全局限流；关闭时按「该令牌下的每个来源 IP」限流。
     */
    public Mono<Boolean> allowIp(Long userId, String clientIp) {
        if (clientIp == null || clientIp.isBlank()) return Mono.just(true);
        String ip = clientIp.trim();
        if (ipEnabled) {
            return checkRate("rate_limit:ip:" + ip, ipMax, ipWindow);
        }
        if (userId == null) return Mono.just(true);
        TokenPolicyService.TokenPolicy policy = policyOf(userId);
        if (!policy.ipRateEnabled()) return Mono.just(true);
        return checkRate("rate_limit:tok:" + userId + ":ip:" + ip, policy.ipRateMax(), policy.ipRateWindow());
    }

    private TokenPolicyService.TokenPolicy policyOf(Long userId) {
        return tokenPolicyService == null ? TokenPolicyService.NONE : tokenPolicyService.get(userId);
    }

    private Mono<Boolean> checkRate(String key, int max, int windowSec) {
        if (liteMode) {
            return Mono.just(checkLocal(key, max, windowSec));
        }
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
                        log.error("rate limit REDIS DOWN, falling back to local: {}", e.toString());
                    } else if (count % 100 == 0) {
                        log.warn("rate limit local fallback #{}", count);
                    }
                    return Mono.just(checkLocal(key, max, windowSec));
                });
    }

    /** 本地 Caffeine 滑动窗口：清理过期时间戳后判断队列长度。 */
    private boolean checkLocal(String key, int max, int windowSec) {
        long now = System.currentTimeMillis();
        long cutoff = now - windowSec * 1000L;
        Deque<Long> queue = localWindows.get(key, k -> new ConcurrentLinkedDeque<>());
        if (queue == null) return true; // 缓存驱逐，放行
        while (!queue.isEmpty() && queue.peekFirst() != null && queue.peekFirst() < cutoff) {
            queue.pollFirst();
        }
        if (queue.size() >= max) {
            return false;
        }
        queue.offerLast(now);
        return true;
    }

    /** 运行时重载全部配置（由 AdminService 在管理员保存设置后触发）. */
    public synchronized void refresh() {
        if (settingService == null) return;
        this.userEnabled = settingService.getBool("rate_limit_user_enabled", true);
        this.userMax = settingService.getInt("rate_limit_user_max", ymlUserMax);
        this.userWindow = settingService.getInt("rate_limit_user_window", ymlUserWindow);

        this.ipEnabled = settingService.getBool("rate_limit_ip_enabled", true);
        this.ipMax = settingService.getInt("rate_limit_ip_max", ymlIpMax);
        this.ipWindow = settingService.getInt("rate_limit_ip_window", ymlIpWindow);

        log.info("RateLimiter refreshed ({}): user enabled={} max={}/{}s, IP enabled={} max={}/{}s",
                liteMode ? "lite" : "full", userEnabled, userMax, userWindow, ipEnabled, ipMax, ipWindow);
    }
}
