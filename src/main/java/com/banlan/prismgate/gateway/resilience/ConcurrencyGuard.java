package com.banlan.prismgate.gateway.resilience;

import com.banlan.prismgate.gateway.exception.GatewayException;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Semaphore;

/**
 * 按来源 IP 的硬性并发限制。
 * 每个 IP 独立一个 Semaphore，不影响其他用户。
 *
 * <p>优先级：SettingService 运行时值 > application.yml 的 ratelimit.concurrency-max（默认 50）。
 * 超限时返回 429 concurrency_limit_exceeded。
 */
@Slf4j
@Component
public class ConcurrencyGuard {

    private final SettingService settingService;
    private final int ymlDefault;
    private final boolean ymlEnabled;
    private volatile int perIpMax;
    private volatile boolean enabled;
    private final Map<String, Semaphore> perIp = new ConcurrentHashMap<>();

    public ConcurrencyGuard(SettingService settingService,
                            @Value("${ratelimit.concurrency-max:50}") int ymlDefault) {
        this(settingService, ymlDefault, true);
    }

    ConcurrencyGuard(SettingService settingService, int ymlDefault, boolean ymlEnabled) {
        this.settingService = settingService;
        this.ymlDefault = ymlDefault;
        this.ymlEnabled = ymlEnabled;
        this.perIpMax = resolveMax();
        this.enabled = resolveEnabled();
        log.info("ConcurrencyGuard init: max={} per IP, enabled={} (ymlDefault={})", perIpMax, enabled, ymlDefault);
    }

    /** @return true 表示获取许可成功，false 表示超限或已禁用 */
    public boolean tryAcquire(String clientIp) {
        if (!enabled) return true; // 禁用时放行
        String ip = clientIp != null ? clientIp : "unknown";
        Semaphore s = perIp.computeIfAbsent(ip, k -> new Semaphore(perIpMax, true));
        return s.tryAcquire();
    }

    /** 释放该 IP 的一个并发许可 */
    public void release(String clientIp) {
        if (clientIp == null) return;
        Semaphore s = perIp.get(clientIp);
        if (s != null) s.release();
    }

    /** 超限时返回的 Mono.error */
    public <T> Mono<T> exceeded() {
        return Mono.error(exceededException());
    }

    /** 超限异常，供 Flux 场景直接用 Flux.error */
    public GatewayException exceededException() {
        return new GatewayException(429, "invalid_request_error",
                "concurrency_limit_exceeded",
                "too many concurrent requests from this IP, retry later");
    }

    /** 运行时重载配置（由 setting 变更触发）. */
    public synchronized void refresh() {
        boolean nextEnabled = resolveEnabled();
        int nextMax = resolveMax();
        if (nextMax == perIpMax && nextEnabled == enabled) return;
        log.info("concurrency updated: enabled={}, per-IP max: {} → {}", nextEnabled, perIpMax, nextMax);
        this.enabled = nextEnabled;
        this.perIpMax = nextMax;
        this.perIp.clear();
    }

    public int getPerIpMax() { return perIpMax; }
    public boolean isEnabled() { return enabled; }

    private int resolveMax() {
        return settingService.getInt("concurrency_max", ymlDefault);
    }

    private boolean resolveEnabled() {
        return settingService.getBool("concurrency_enabled", ymlEnabled);
    }
}
