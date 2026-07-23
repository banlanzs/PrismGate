package com.banlan.prismgate.core.service;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

import java.time.Duration;

/**
 * 应用就绪后异步回填缺失 cost。延迟启动 + 限量，避免 1 核机器启动瞬间与 Spring/Flyway 抢 CPU。
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class OfficialCostBackfill {
    private final LogService logService;

    @EventListener(ApplicationReadyEvent.class)
    public void backfillOnStartup() {
        Mono.delay(Duration.ofSeconds(30))
                .then(logService.backfillMissingCosts(200))
                .doOnNext(updated -> log.info("官方模型价格回填完成: {} 条", updated))
                .doOnError(error -> log.warn("官方模型价格回填失败: {}", error.toString()))
                .subscribe();
    }
}
