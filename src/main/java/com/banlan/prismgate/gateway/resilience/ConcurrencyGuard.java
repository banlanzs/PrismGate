package com.banlan.prismgate.gateway.resilience;

import com.banlan.prismgate.gateway.exception.GatewayException;
import com.banlan.prismgate.infra.metrics.GatewayRequestMetrics;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.DependsOn;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Semaphore;

/**
 * 按来源 IP 的硬性并发限制。
 * 每个 IP 独立一个 Semaphore，不影响其他用户。
 *
 * <p>启动时先用 yml 默认值，再通过 {@link #refresh()} 从 DB 加载已保存的管理员设置。
 * 管理员修改设置后由 AdminService 调用 refresh() 热重载。
 * 超限时返回 429 concurrency_limit_exceeded。
 */
@Slf4j
@Component
@DependsOn("settingService")
public class ConcurrencyGuard {

    @Value("${ratelimit.concurrency-max:5}")
    private int ymlDefault;

    // 运行时可变值
    private volatile int perIpMax;
    private volatile boolean enabled = true;
    private final Map<String, Semaphore> perIp = new ConcurrentHashMap<>();

    // 延迟注入，避免启动时构造器中依赖 SettingService
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private SettingService settingService;

    // 全局开关关闭时改读令牌级策略
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private TokenPolicyService tokenPolicyService;

    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private GatewayRequestMetrics requestMetrics;

    public ConcurrencyGuard() {
        // 空构造，@Value 在 PostConstruct 前注入
    }

    @jakarta.annotation.PostConstruct
    void init() {
        this.perIpMax = ymlDefault;
        // 从 DB 加载已保存的管理员设置（覆盖 yml 默认值）
        refresh();
        log.info("ConcurrencyGuard init: max={} per IP, enabled={}", perIpMax, enabled);
    }

    /** 防止海量不同 IP 导致 map 无限增长（粗暴：超限整体清空，下次按需重建）. */
    private static final int MAX_IP_ENTRIES = 10_000;

    /** 放行且无需释放（该维度未启用）. release() 收到它直接返回. */
    private static final String NO_LIMIT = "";

    /**
     * 获取一个并发许可。全局开关开启时按来源 IP 限制；关闭时按「该令牌下的每个来源 IP」限制。
     *
     * <p>返回实际使用的 key 而非 boolean：acquire 与 release 之间配置可能被改（全局/令牌模式切换、
     * map 重建），若 release 时重新推导 key 会释放到另一个 Semaphore 上，导致原信号量永久少一个许可。
     *
     * @return 许可句柄，原样传给 {@link #release(String)}；null 表示超限
     */
    public String acquire(Long userId, String clientIp) {
        String ip = clientIp != null ? clientIp : "unknown";
        final int capacity;
        final String key;
        if (enabled) {
            capacity = perIpMax;
            key = ip;
        } else {
            TokenPolicyService.TokenPolicy policy =
                    tokenPolicyService == null ? TokenPolicyService.NONE : tokenPolicyService.get(userId);
            if (!policy.concurrencyEnabled()) return NO_LIMIT;
            capacity = policy.concurrencyMax();
            key = "tok:" + userId + ":" + ip;
        }
        if (perIp.size() > MAX_IP_ENTRIES) {
            perIp.clear();
        }
        Semaphore s = perIp.computeIfAbsent(key, k -> new Semaphore(capacity, true));
        if (!s.tryAcquire()) {
            if (requestMetrics != null) {
                requestMetrics.recordRejected("concurrency");
            }
            return null;
        }
        return key;
    }

    /** 释放 {@link #acquire} 返回的许可. */
    public void release(String permit) {
        if (permit == null || permit.isEmpty()) return;
        Semaphore s = perIp.get(permit);
        if (s != null) s.release();
    }

    public <T> Mono<T> exceeded() {
        return Mono.error(exceededException());
    }

    public GatewayException exceededException() {
        return new GatewayException(429, "invalid_request_error",
                "concurrency_limit_exceeded",
                "too many concurrent requests from this IP, retry later");
    }

    /** 运行时重载配置（由 AdminService 在管理员保存设置后触发）. */
    public synchronized void refresh() {
        if (settingService == null) return;
        boolean nextEnabled = settingService.getBool("concurrency_enabled", true);
        int nextMax = settingService.getInt("concurrency_max", ymlDefault);
        if (nextMax == perIpMax && nextEnabled == enabled) return;
        log.info("concurrency updated: enabled={}, per-IP max: {} → {}", nextEnabled, perIpMax, nextMax);
        this.enabled = nextEnabled;
        this.perIpMax = nextMax;
        this.perIp.clear();
    }

    /**
     * 丢弃全部信号量，下次按最新配置重建。令牌级并发上限被改后调用（容量固化在 Semaphore 里）。
     * in-flight 请求随后的 release 会落空，但对应信号量已被丢弃，不会泄漏。
     */
    public void reset() {
        perIp.clear();
    }

    public int getPerIpMax() { return perIpMax; }
    public boolean isEnabled() { return enabled; }
}
