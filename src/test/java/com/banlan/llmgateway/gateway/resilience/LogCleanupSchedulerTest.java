package com.banlan.llmgateway.gateway.resilience;

import com.banlan.llmgateway.infra.mapper.DebugLogMapper;
import com.banlan.llmgateway.infra.mapper.UsageLogMapper;
import org.junit.jupiter.api.Test;
import org.springframework.scheduling.annotation.Scheduled;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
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
    void scheduledCleanup_checksExpirationEveryMinute() throws Exception {
        Scheduled scheduled = LogCleanupScheduler.class
                .getMethod("cleanupOldLogs")
                .getAnnotation(Scheduled.class);

        assertThat(scheduled).isNotNull();
        assertThat(scheduled.fixedDelay()).isEqualTo(60_000);
        assertThat(scheduled.initialDelay()).isEqualTo(60_000);
    }
}
