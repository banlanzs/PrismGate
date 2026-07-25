package com.banlan.prismgate.core.service;

import com.banlan.prismgate.gateway.resilience.SettingService;
import com.banlan.prismgate.infra.entity.DebugLog;
import com.banlan.prismgate.infra.entity.UsageLog;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class DebugLogPolicyTest {

    @Test
    void enabledSwitch_attachesDebugLog() {
        SettingService settings = mock(SettingService.class);
        when(settings.getBool(DebugLogPolicy.ENABLED_KEY, false)).thenReturn(true);
        UsageLog usageLog = new UsageLog();

        DebugLogPolicy.attach(usageLog, DebugLogPolicy.enabled(settings), DebugLog::new);

        assertThat(usageLog.getDebugLog()).isNotNull();
    }

    @Test
    void disabledSwitch_doesNotAttachDebugLog() {
        SettingService settings = mock(SettingService.class);
        when(settings.getBool(DebugLogPolicy.ENABLED_KEY, false)).thenReturn(false);
        UsageLog usageLog = new UsageLog();

        DebugLogPolicy.attach(usageLog, DebugLogPolicy.enabled(settings), DebugLog::new);

        assertThat(usageLog.getDebugLog()).isNull();
    }

    @Test
    void captureMode_keepsFullDebugAndSamplesFailuresSeparately() {
        SettingService settings = mock(SettingService.class);
        when(settings.getBool(DebugLogPolicy.ENABLED_KEY, false)).thenReturn(true);
        when(settings.getInt(DebugLogPolicy.FAILURE_SAMPLE_PERCENT_KEY, 0)).thenReturn(0);

        assertThat(DebugLogPolicy.mode(settings, 17L))
                .isEqualTo(DebugLogPolicy.CaptureMode.FULL);

        when(settings.getBool(DebugLogPolicy.ENABLED_KEY, false)).thenReturn(false);
        when(settings.getInt(DebugLogPolicy.FAILURE_SAMPLE_PERCENT_KEY, 0)).thenReturn(100);
        assertThat(DebugLogPolicy.mode(settings, 17L))
                .isEqualTo(DebugLogPolicy.CaptureMode.FAILURE_SAMPLE);

        when(settings.getInt(DebugLogPolicy.FAILURE_SAMPLE_PERCENT_KEY, 0)).thenReturn(0);
        assertThat(DebugLogPolicy.mode(settings, 17L))
                .isEqualTo(DebugLogPolicy.CaptureMode.NONE);
    }

    @Test
    void failureSample_attachesOnlyForFailedRequests() {
        UsageLog success = new UsageLog();
        DebugLogPolicy.attach(success, DebugLogPolicy.CaptureMode.FAILURE_SAMPLE,
                false, DebugLog::new);
        assertThat(success.getDebugLog()).isNull();

        UsageLog failure = new UsageLog();
        DebugLogPolicy.attach(failure, DebugLogPolicy.CaptureMode.FAILURE_SAMPLE,
                true, DebugLog::new);
        assertThat(failure.getDebugLog()).isNotNull();
    }

    @Test
    void truncateBody_limitsUtf8BytesAndKeepsThePrefixDecodable() {
        byte[] result = DebugLogPolicy.truncateBody("你好".repeat(100), 5);

        assertThat(result).hasSizeLessThanOrEqualTo(5);
        assertThat(new String(result, StandardCharsets.UTF_8)).isEqualTo("你");
    }
}
