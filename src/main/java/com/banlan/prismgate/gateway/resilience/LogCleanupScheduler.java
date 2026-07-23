package com.banlan.prismgate.gateway.resilience;

import com.banlan.prismgate.infra.entity.DebugLog;
import com.banlan.prismgate.infra.entity.UsageLog;
import com.banlan.prismgate.infra.mapper.DebugLogMapper;
import com.banlan.prismgate.infra.mapper.UsageLogMapper;
import com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper;
import jakarta.annotation.PostConstruct;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.LocalDateTime;
import java.time.ZoneOffset;

/**
 * 定时清理日志：请求日志最多保留 30 天，并可按设置周期清空全部记录。
 * debug_log 仍按 SettingService 的 debug_log_retention_minutes 分钟删除。
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class LogCleanupScheduler {

    private static final int MAX_REQUEST_LOG_RETENTION_DAYS = 30;
    private static final String CLEAR_INTERVAL_KEY = "request_log_clear_interval_days";
    private static final String LAST_CLEARED_AT_KEY = "request_log_last_cleared_at";

    private final UsageLogMapper usageLogMapper;
    private final DebugLogMapper debugLogMapper;
    private final SettingService settingService;

    @PostConstruct
    void cleanupDebugOnStartup() {
        if (!settingService.getBool("debug_log_enabled", false)) {
            int deleted = debugLogMapper.delete(null);
            if (deleted > 0) {
                log.info("调试日志未启用，启动时清空历史调试日志 {} 条", deleted);
            }
        } else {
            cleanupDebugLogs();
        }
        cleanupZombieUsageLogs();
    }

    /** 启动时清理僵尸日志: 网关重启/崩溃时未完成的 status=2 记录标记为失败. */
    void cleanupZombieUsageLogs() {
        LocalDateTime cutoff = LocalDateTime.now(ZoneOffset.UTC).minusMinutes(5);
        var zombies = usageLogMapper.selectList(
                new LambdaQueryWrapper<UsageLog>()
                        .eq(UsageLog::getStatus, 2)
                        .lt(UsageLog::getCreatedAt, cutoff));
        if (zombies.isEmpty()) return;
        for (UsageLog z : zombies) {
            z.setStatus(0);
            z.setStatusCode(503);
            z.setMessage("gateway restart: request was not completed");
            usageLogMapper.updateById(z);
        }
        log.info("启动时清理僵尸处理中日志 {} 条 (status=2 → 503)", zombies.size());
    }

    @Scheduled(fixedDelay = 60_000, initialDelay = 60_000)
    public void cleanupOldLogs() {
        cleanupExpiredUsageLogs();
        cleanupUsageLogsByInterval();
        cleanupDebugLogs();
        cleanupZombieUsageLogs();
    }

    private void cleanupExpiredUsageLogs() {
        LocalDateTime cutoff = LocalDateTime.now(ZoneOffset.UTC)
                .minusDays(MAX_REQUEST_LOG_RETENTION_DAYS);
        int deleted = usageLogMapper.delete(
                new LambdaQueryWrapper<UsageLog>().lt(UsageLog::getCreatedAt, cutoff));
        if (deleted > 0) {
            log.info("清理 30 天前过期请求日志 {} 条", deleted);
        }
    }

    private void cleanupUsageLogsByInterval() {
        int intervalDays = settingService.getInt(CLEAR_INTERVAL_KEY, 30);
        intervalDays = Math.min(30, Math.max(1, intervalDays));
        LocalDateTime now = LocalDateTime.now(ZoneOffset.UTC);
        String lastClearedValue = settingService.get(LAST_CLEARED_AT_KEY, "");
        if (lastClearedValue.isBlank()) {
            markUsageLogsCleared(now);
            return;
        }

        LocalDateTime lastCleared;
        try {
            lastCleared = LocalDateTime.parse(lastClearedValue);
        } catch (RuntimeException e) {
            markUsageLogsCleared(now);
            return;
        }
        if (lastCleared.plusDays(intervalDays).isAfter(now)) return;

        int deleted = usageLogMapper.delete(null);
        markUsageLogsCleared(now);
        log.info("按 {} 天周期清理全部请求日志 {} 条", intervalDays, deleted);
    }

    private void markUsageLogsCleared(LocalDateTime time) {
        settingService.set(LAST_CLEARED_AT_KEY, time.toString());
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