package com.banlan.llmgateway.gateway.resilience;

import com.banlan.llmgateway.infra.entity.DebugLog;
import com.banlan.llmgateway.infra.entity.UsageLog;
import com.banlan.llmgateway.infra.mapper.DebugLogMapper;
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
 * - usage_log 按 retentionDays 天删除
 * - debug_log 按 retentionMinutes 分钟删除（临时存储，不永久保留）
 * - usage_log 删除时 debug_log 有 FK CASCADE 联动，但主动清理 debug_log 更及时
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class LogCleanupScheduler {

    private final UsageLogMapper usageLogMapper;
    private final DebugLogMapper debugLogMapper;

    @Value("${gateway.log.retention-days:30}")
    private int retentionDays;

    @Value("${gateway.log.debug-retention-minutes:30}")
    private int debugRetentionMinutes;

    @Scheduled(fixedRate = 3600_000, initialDelay = 300_000) // 启动后 5 分钟首次执行，之后每小时
    public void cleanupOldLogs() {
        cleanupUsageLogs();
        cleanupDebugLogs();
    }

    private void cleanupUsageLogs() {
        if (retentionDays <= 0) return;
        LocalDateTime cutoff = LocalDateTime.now(ZoneOffset.UTC).minusDays(retentionDays);
        int deleted = usageLogMapper.delete(
                new LambdaQueryWrapper<UsageLog>().lt(UsageLog::getCreatedAt, cutoff));
        if (deleted > 0) {
            log.info("清理 {} 天前过期日志 {} 条", retentionDays, deleted);
        }
    }

    /** 清理过期的 debug_log（临时存储，按分钟淘汰）. */
    private void cleanupDebugLogs() {
        if (debugRetentionMinutes <= 0) return;
        LocalDateTime cutoff = LocalDateTime.now(ZoneOffset.UTC).minusMinutes(debugRetentionMinutes);
        int deleted = debugLogMapper.delete(
                new LambdaQueryWrapper<DebugLog>().lt(DebugLog::getCreatedAt, cutoff));
        if (deleted > 0) {
            log.info("清理 {} 分钟前过期调试日志 {} 条", debugRetentionMinutes, deleted);
        }
    }
}
