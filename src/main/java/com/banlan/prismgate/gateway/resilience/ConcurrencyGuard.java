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

    /** @return true 表示获取许可成功，false 表示超限或已禁用 */
    public boolean tryAcquire(String clientIp) {
        if (!enabled) return true;
        String ip = clientIp != null ? clientIp : "unknown";
        if (perIp.size() > MAX_IP_ENTRIES) {
            perIp.clear();
        }
        Semaphore s = perIp.computeIfAbsent(ip, k -> new Semaphore(perIpMax, true));
        boolean acquired = s.tryAcquire();
        if (!acquired && requestMetrics != null) {
            requestMetrics.recordRejected("concurrency");
        }
        return acquired;
    }

    /** 释放该 IP 的一个并发许可 */
    public void release(String clientIp) {
        String ip = clientIp != null ? clientIp : "unknown";
        Semaphore s = perIp.get(ip);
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

    public int getPerIpMax() { return perIpMax; }
    public boolean isEnabled() { return enabled; }
}
