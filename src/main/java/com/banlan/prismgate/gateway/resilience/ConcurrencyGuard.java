package com.banlan.prismgate.gateway.resilience;

import com.banlan.prismgate.gateway.exception.GatewayException;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

import java.util.concurrent.Semaphore;

/**
 * 硬性并发请求数限制（区别于 RPM 速率限制）。
 * 基于 Java Semaphore，不依赖 Redis，避免 Redis 抖动导致并发控制失效。
 *
 * <p>优先级：SettingService 运行时值 > application.yml 的 ratelimit.concurrency-max（默认 50）。
 * 超限时返回 429 concurrency_limit_exceeded。
 */
@Slf4j
@Component
public class ConcurrencyGuard {

    private final SettingService settingService;
    private final int ymlDefault;
    private volatile Semaphore semaphore;
    private volatile int currentMax;

    public ConcurrencyGuard(SettingService settingService,
                            @Value("${ratelimit.concurrency-max:50}") int ymlDefault) {
        this.settingService = settingService;
        this.ymlDefault = ymlDefault;
        this.currentMax = resolveMax();
        this.semaphore = new Semaphore(currentMax, true);
        log.info("ConcurrencyGuard init: max={} (ymlDefault={})", currentMax, ymlDefault);
    }

    /** @return true 表示获取许可成功，false 表示超限 */
    public boolean tryAcquire() {
        return semaphore.tryAcquire();
    }

    /** 释放一个并发许可 */
    public void release() {
        semaphore.release();
    }

    /** 超限时返回的 Mono.error */
    public <T> Mono<T> exceeded() {
        return Mono.error(exceededException());
    }

    /** 超限异常，供 Flux 场景直接用 Flux.error */
    public GatewayException exceededException() {
        return new GatewayException(429, "invalid_request_error",
                "concurrency_limit_exceeded",
                "too many concurrent requests, retry later");
    }

    /** 尝试获取并发许可，成功继续，失败返回 429 */
    public Mono<Boolean> guard() {
        if (tryAcquire()) {
            return Mono.just(true);
        }
        return exceeded();
    }

    /** 运行时重载 maxConcurrency（由 setting 变更触发）. */
    public synchronized void refresh() {
        int next = resolveMax();
        if (next == currentMax) return;
        int available = semaphore.availablePermits();
        int used = currentMax - available;
        Semaphore oldSem = this.semaphore;
        this.semaphore = new Semaphore(next, true);
        this.semaphore.drainPermits();
        if (next > used) {
            this.semaphore.release(next - used);
        }
        this.currentMax = next;
        log.info("concurrency max updated: {} → {} (in-flight: {})", currentMax, next, used);
    }

    public int availablePermits() {
        return semaphore.availablePermits();
    }

    private int resolveMax() {
        // DB 运行时值优先，未设则用 application.yml 默认值
        return settingService.getInt("concurrency_max", ymlDefault);
    }
}
