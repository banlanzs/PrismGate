package com.banlan.prismgate.gateway.resilience;

import com.banlan.prismgate.core.service.UsageLogWriteBuffer;
import com.banlan.prismgate.infra.entity.DebugLog;
import com.banlan.prismgate.infra.entity.UsageLog;
import com.banlan.prismgate.infra.mapper.DebugLogMapper;
import com.banlan.prismgate.infra.mapper.UsageLogMapper;
import com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper;
import jakarta.annotation.PostConstruct;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.LocalDateTime;
import java.time.ZoneOffset;

/**
 * 定时清理日志：请求日志最多保留 30 天，并可按设置周期清空全部记录。
 * debug_log 仍按 SettingService 的 debug_log_retention_minutes 分钟删除。
 */
@Slf4j
@Component
public class LogCleanupScheduler {

    private static final int MAX_REQUEST_LOG_RETENTION_DAYS = 30;
    private static final String CLEAR_INTERVAL_KEY = "request_log_clear_interval_days";
    private static final String LAST_CLEARED_AT_KEY = "request_log_last_cleared_at";
    /** 单条 DELETE 的行数上限：避免积压时一次删掉百万行造成长事务锁表、撑爆 undo/binlog。 */
    private static final int DELETE_BATCH_SIZE = 2000;
    /** 单轮最多删几批；没删完留给下一次调度（60s 后），保证清理任务本身不长时间占用连接。 */
    private static final int MAX_BATCHES_PER_RUN = 50;

    private final UsageLogMapper usageLogMapper;
    private final DebugLogMapper debugLogMapper;
    private final SettingService settingService;
    private final UsageLogWriteBuffer usageLogWriteBuffer;

    @Autowired
    public LogCleanupScheduler(UsageLogMapper usageLogMapper,
                                DebugLogMapper debugLogMapper,
                                SettingService settingService,
                                UsageLogWriteBuffer usageLogWriteBuffer) {
        this.usageLogMapper = usageLogMapper;
        this.debugLogMapper = debugLogMapper;
        this.settingService = settingService;
        this.usageLogWriteBuffer = usageLogWriteBuffer;
    }

    /** 保留测试/嵌入式调用的旧构造器；生产 Bean 使用带缓冲区的构造器。 */
    public LogCleanupScheduler(UsageLogMapper usageLogMapper,
                               DebugLogMapper debugLogMapper,
                               SettingService settingService) {
        this(usageLogMapper, debugLogMapper, settingService, null);
    }

    @PostConstruct
    void cleanupDebugOnStartup() {
        if (!flushPendingUsageLogs()) return;
        boolean debugEnabled = settingService.getBool(
                com.banlan.prismgate.core.service.DebugLogPolicy.ENABLED_KEY, false);
        int failureSamplePercent = Math.min(100, Math.max(0, settingService.getInt(
                com.banlan.prismgate.core.service.DebugLogPolicy.FAILURE_SAMPLE_PERCENT_KEY, 0)));
        if (!debugEnabled && failureSamplePercent == 0) {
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
        int updated = usageLogMapper.markZombiesFailed(
                cutoff, "gateway restart: request was not completed");
        if (updated > 0) {
            log.info("启动时清理僵尸处理中日志 {} 条 (status=2 → 503)", updated);
        }
    }

    @Scheduled(fixedDelay = 60_000, initialDelay = 60_000)
    public void cleanupOldLogs() {
        if (!flushPendingUsageLogs()) return;
        cleanupExpiredUsageLogs();
        cleanupUsageLogsByInterval();
        cleanupDebugLogs();
        cleanupZombieUsageLogs();
    }

    private void cleanupExpiredUsageLogs() {
        LocalDateTime cutoff = LocalDateTime.now(ZoneOffset.UTC)
                .minusDays(MAX_REQUEST_LOG_RETENTION_DAYS);
        int deleted = deleteInBatches(() -> new LambdaQueryWrapper<UsageLog>()
                .lt(UsageLog::getCreatedAt, cutoff)
                .last("LIMIT " + DELETE_BATCH_SIZE));
        if (deleted > 0) {
            log.info("清理 30 天前过期请求日志 {} 条", deleted);
        }
    }

    /**
     * 分批删除直到删不动或达到单轮上限。剩余部分交给下一次调度，
     * 用多个短事务替代一个大事务，避免锁表与复制延迟。
     */
    private int deleteInBatches(java.util.function.Supplier<LambdaQueryWrapper<UsageLog>> wrapper) {
        int total = 0;
        for (int i = 0; i < MAX_BATCHES_PER_RUN; i++) {
            int deleted = usageLogMapper.delete(wrapper.get());
            total += deleted;
            if (deleted < DELETE_BATCH_SIZE) break;
        }
        return total;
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

        // 同样分批：全表清空若一次提交，表大时会长时间锁住写入
        int deleted = deleteInBatches(() -> new LambdaQueryWrapper<UsageLog>()
                .last("LIMIT " + DELETE_BATCH_SIZE));
        markUsageLogsCleared(now);
        log.info("按 {} 天周期清理全部请求日志 {} 条", intervalDays, deleted);
    }

    private void markUsageLogsCleared(LocalDateTime time) {
        settingService.set(LAST_CLEARED_AT_KEY, time.toString());
    }

    /** 清理过期的 debug_log（临时存储，按分钟淘汰，时长由前端设置页控制）. */
    private void cleanupDebugLogs() {
        int minutes = settingService.getInt(
                com.banlan.prismgate.core.service.DebugLogPolicy.RETENTION_MINUTES_KEY, 30);
        if (minutes <= 0) return;
        LocalDateTime cutoff = LocalDateTime.now(ZoneOffset.UTC).minusMinutes(minutes);
        // debug_log 单条体积大（含完整请求/响应体），更要避免一次删太多撑爆 undo
        int deleted = 0;
        for (int i = 0; i < MAX_BATCHES_PER_RUN; i++) {
            int n = debugLogMapper.delete(new LambdaQueryWrapper<DebugLog>()
                    .lt(DebugLog::getCreatedAt, cutoff)
                    .last("LIMIT " + DELETE_BATCH_SIZE));
            deleted += n;
            if (n < DELETE_BATCH_SIZE) break;
        }
        if (deleted > 0) {
            log.info("清理 {} 分钟前过期调试日志 {} 条", minutes, deleted);
        }
    }

    private boolean flushPendingUsageLogs() {
        if (usageLogWriteBuffer == null) return true;
        if (!usageLogWriteBuffer.flushAndAwait(Duration.ofSeconds(2))) {
            log.warn("清理任务开始前未能在限定时间内刷新完成请求日志");
            return false;
        }
        return true;
    }
}
