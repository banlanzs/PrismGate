package com.banlan.llmgateway.gateway.resilience;

import com.banlan.llmgateway.infra.entity.DebugLog;
import com.banlan.llmgateway.infra.entity.UsageLog;
import com.banlan.llmgateway.infra.mapper.DebugLogMapper;
import com.banlan.llmgateway.infra.mapper.UsageLogMapper;
import com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper;
import jakarta.annotation.PostConstruct;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.LocalDateTime;
import java.time.ZoneOffset;

/**
 * 定时清理过期日志 — 对标 reference/ccLoad 的 cleanupOldLogsLoop (Go 版).
 * - usage_log 按 retentionDays 天删除 (application.yml)
 * - debug_log 按 SettingService 的 debug_log_retention_minutes 分钟删除（前端可改）
 * - 启动时立即清理 debug_log：未启用则清空，已启用则删除过期记录
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class LogCleanupScheduler {

    private final UsageLogMapper usageLogMapper;
    private final DebugLogMapper debugLogMapper;
    private final SettingService settingService;

    @Value("${gateway.log.retention-days:30}")
    private int retentionDays;

    @PostConstruct
    void cleanupDebugOnStartup() {
        if (!settingService.getBool("debug_log_enabled", false)) {
            int deleted = debugLogMapper.delete(null);
            if (deleted > 0) {
                log.info("调试日志未启用，启动时清空历史调试日志 {} 条", deleted);
            }
            return;
        }
        cleanupDebugLogs();
    }

    @Scheduled(fixedDelay = 60_000, initialDelay = 60_000)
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

    /** 清理过期的 debug_log（临时存储，按分钟淘汰，时长由前端设置页控制）. */
    private void cleanupDebugLogs() {
        int minutes = settingService.getInt("debug_log_retention_minutes", 30);
        if (minutes <= 0) return;
        LocalDateTime cutoff = LocalDateTime.now(ZoneOffset.UTC).minusMinutes(minutes);
        int deleted = debugLogMapper.delete(
                new LambdaQueryWrapper<DebugLog>().lt(DebugLog::getCreatedAt, cutoff));
        if (deleted > 0) {
            log.info("清理 {} 分钟前过期调试日志 {} 条", minutes, deleted);
        }
    }
}
