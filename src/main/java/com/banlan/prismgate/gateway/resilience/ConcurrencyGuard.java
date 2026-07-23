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
    private volatile int perIpMax;
    private final Map<String, Semaphore> perIp = new ConcurrentHashMap<>();

    public ConcurrencyGuard(SettingService settingService,
                            @Value("${ratelimit.concurrency-max:50}") int ymlDefault) {
        this.settingService = settingService;
        this.ymlDefault = ymlDefault;
        this.perIpMax = resolveMax();
        log.info("ConcurrencyGuard init: max={} per IP (ymlDefault={})", perIpMax, ymlDefault);
    }

    /** @return true 表示获取许可成功，false 表示该 IP 超限 */
    public boolean tryAcquire(String clientIp) {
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

    /** 运行时重载 perIpMax（由 setting 变更触发）. */
    public synchronized void refresh() {
        int next = resolveMax();
        if (next == perIpMax) return;
        log.info("concurrency per-IP max updated: {} → {}", perIpMax, next);
        this.perIpMax = next;
        // 重建所有 semaphore：新请求用新上限，旧 semaphore 会随 in-flight 完成后被 GC
        this.perIp.clear();
    }

    public int getPerIpMax() { return perIpMax; }

    private int resolveMax() {
        return settingService.getInt("concurrency_max", ymlDefault);
    }
}
