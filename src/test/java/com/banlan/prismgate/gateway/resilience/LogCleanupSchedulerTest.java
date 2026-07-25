package com.banlan.prismgate.gateway.resilience;

import com.banlan.prismgate.core.service.UsageLogWriteBuffer;
import com.banlan.prismgate.infra.mapper.DebugLogMapper;
import com.banlan.prismgate.infra.mapper.UsageLogMapper;
import org.junit.jupiter.api.Test;
import org.springframework.scheduling.annotation.Scheduled;

import java.time.LocalDateTime;
import java.time.ZoneOffset;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class LogCleanupSchedulerTest {

    @Test
    void startup_removesExpiredDebugLogsWhenCollectionIsEnabled() {
        DebugLogMapper debugLogMapper = mock(DebugLogMapper.class);
        SettingService settingService = mock(SettingService.class);
        when(settingService.getBool("debug_log_enabled", false)).thenReturn(true);
        when(settingService.getInt("debug_log_retention_minutes", 30)).thenReturn(5);

        LogCleanupScheduler scheduler = new LogCleanupScheduler(
                mock(UsageLogMapper.class), debugLogMapper, settingService);

        scheduler.cleanupDebugOnStartup();

        verify(debugLogMapper).delete(any());
    }

    @Test
    void startup_keepsSampledFailureSnapshotsWhenFullDebugIsDisabled() {
        DebugLogMapper debugLogMapper = mock(DebugLogMapper.class);
        SettingService settingService = mock(SettingService.class);
        when(settingService.getBool("debug_log_enabled", false)).thenReturn(false);
        when(settingService.getInt("debug_failure_sample_percent", 0)).thenReturn(10);
        when(settingService.getInt("debug_log_retention_minutes", 30)).thenReturn(30);

        LogCleanupScheduler scheduler = new LogCleanupScheduler(
                mock(UsageLogMapper.class), debugLogMapper, settingService);

        scheduler.cleanupDebugOnStartup();

        verify(debugLogMapper).delete(any());
        verify(debugLogMapper, never()).delete(isNull());
    }

    @Test
    void scheduledCleanup_checksExpirationEveryMinute() throws Exception {
        Scheduled scheduled = LogCleanupScheduler.class
                .getMethod("cleanupOldLogs")
                .getAnnotation(Scheduled.class);

        assertThat(scheduled).isNotNull();
        assertThat(scheduled.fixedDelay()).isEqualTo(60_000);
        assertThat(scheduled.initialDelay()).isEqualTo(60_000);
    }

    @Test
    void scheduledCleanup_alwaysRemovesLogsOlderThanThirtyDays() {
        UsageLogMapper usageLogMapper = mock(UsageLogMapper.class);
        SettingService settingService = mock(SettingService.class);
        when(settingService.getInt("request_log_clear_interval_days", 30)).thenReturn(7);
        when(settingService.get("request_log_last_cleared_at", ""))
                .thenReturn(LocalDateTime.now(ZoneOffset.UTC).toString());
        LogCleanupScheduler scheduler = new LogCleanupScheduler(
                usageLogMapper, mock(DebugLogMapper.class), settingService);

        scheduler.cleanupOldLogs();

        verify(usageLogMapper, times(1)).delete(any());
        verify(usageLogMapper, never()).delete(isNull());
    }

    @Test
    void scheduledCleanup_clearsAllLogsWhenCycleIsDue() {
        UsageLogMapper usageLogMapper = mock(UsageLogMapper.class);
        SettingService settingService = mock(SettingService.class);
        when(settingService.getInt("request_log_clear_interval_days", 30)).thenReturn(7);
        when(settingService.get("request_log_last_cleared_at", ""))
                .thenReturn(LocalDateTime.now(ZoneOffset.UTC).minusDays(8).toString());
        LogCleanupScheduler scheduler = new LogCleanupScheduler(
                usageLogMapper, mock(DebugLogMapper.class), settingService);

        scheduler.cleanupOldLogs();

        verify(usageLogMapper).delete(isNull());
        verify(settingService).set(eq("request_log_last_cleared_at"), anyString());
    }

    @Test
    void scheduledCleanup_initializesCycleWithoutClearingAllLogs() {
        UsageLogMapper usageLogMapper = mock(UsageLogMapper.class);
        SettingService settingService = mock(SettingService.class);
        when(settingService.getInt("request_log_clear_interval_days", 30)).thenReturn(7);
        when(settingService.get("request_log_last_cleared_at", "")).thenReturn("");
        LogCleanupScheduler scheduler = new LogCleanupScheduler(
                usageLogMapper, mock(DebugLogMapper.class), settingService);

        scheduler.cleanupOldLogs();

        verify(usageLogMapper, never()).delete(isNull());
        verify(settingService).set(eq("request_log_last_cleared_at"), anyString());
    }

    @Test
    void scheduledCleanup_flushesPendingCompletionLogsBeforeDeleting() {
        UsageLogWriteBuffer writeBuffer = mock(UsageLogWriteBuffer.class);
        SettingService settingService = mock(SettingService.class);
        when(writeBuffer.flushAndAwait(any())).thenReturn(true);
        when(settingService.getInt("request_log_clear_interval_days", 30)).thenReturn(7);
        when(settingService.get("request_log_last_cleared_at", "")).thenReturn("");
        LogCleanupScheduler scheduler = new LogCleanupScheduler(
                mock(UsageLogMapper.class), mock(DebugLogMapper.class),
                settingService, writeBuffer);

        scheduler.cleanupOldLogs();

        verify(writeBuffer).flushAndAwait(any());
    }
}
