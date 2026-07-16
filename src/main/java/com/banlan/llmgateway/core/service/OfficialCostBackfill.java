package com.banlan.llmgateway.core.service;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;

/** 在应用可用后回填历史日志中能按官方价格表识别的费用。 */
@Slf4j
@Component
@RequiredArgsConstructor
public class OfficialCostBackfill {
    private final LogService logService;

    @EventListener(ApplicationReadyEvent.class)
    public void backfillOnStartup() {
        logService.backfillMissingCosts()
                .doOnNext(updated -> log.info("官方模型价格回填完成: {} 条", updated))
                .doOnError(error -> log.warn("官方模型价格回填失败: {}", error.toString()))
                .subscribe();
    }
}
