package com.banlan.llmgateway.gateway.resilience;

import com.banlan.llmgateway.infra.entity.UsageLog;
import com.banlan.llmgateway.infra.mapper.UsageLogMapper;
import com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.LocalDateTime;
import java.time.ZoneOffset;

/**
 * 定时清理过期日志 — 对标 reference/ccLoad 的 cleanupOldLogsLoop (Go 版).
 * 每小时检查一次，删除 retentionDays 天前的 usage_log。
 * debug_log 有 FK CASCADE ON DELETE，随主记录联动删除。
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class LogCleanupScheduler {

    private final UsageLogMapper usageLogMapper;

    @Value("${gateway.log.retention-days:30}")
    private int retentionDays;

    @Scheduled(fixedRate = 3600_000, initialDelay = 300_000) // 启动后 5 分钟首次执行，之后每小时
    public void cleanupOldLogs() {
        if (retentionDays <= 0) return;
        LocalDateTime cutoff = LocalDateTime.now(ZoneOffset.UTC).minusDays(retentionDays);
        int deleted = usageLogMapper.delete(
                new LambdaQueryWrapper<UsageLog>().lt(UsageLog::getCreatedAt, cutoff));
        if (deleted > 0) {
            log.info("清理 {} 天前过期日志 {} 条", retentionDays, deleted);
        }
    }
}
