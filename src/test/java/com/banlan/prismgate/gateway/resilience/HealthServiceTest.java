package com.banlan.prismgate.gateway.resilience;

import com.banlan.prismgate.infra.entity.Channel;
import com.banlan.prismgate.infra.mapper.ChannelMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.LocalDateTime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class HealthServiceTest {

    private ChannelMapper mapper;
    private SettingService settingService;
    private HealthService healthService;

    @BeforeEach
    void setUp() {
        mapper = mock(ChannelMapper.class);
        settingService = mock(SettingService.class);
        when(settingService.getBool(HealthService.CIRCUIT_BREAKER_ENABLED_KEY, true)).thenReturn(true);
        healthService = spy(new HealthService(mapper, settingService));
    }

    @Test
    void isChannelLevelFailure_countsUpstreamAndAuthProblems() {
        assertThat(healthService.isChannelLevelFailure(null)).isTrue();
        assertThat(healthService.isChannelLevelFailure(0)).isTrue();
        assertThat(healthService.isChannelLevelFailure(500)).isTrue();
        assertThat(healthService.isChannelLevelFailure(502)).isTrue();
        assertThat(healthService.isChannelLevelFailure(401)).isTrue();
        assertThat(healthService.isChannelLevelFailure(403)).isTrue();
        assertThat(healthService.isChannelLevelFailure(429)).isTrue();
        assertThat(healthService.isChannelLevelFailure(402)).isTrue();
    }

    @Test
    void isChannelLevelFailure_skipsClientRequestErrors() {
        assertThat(healthService.isChannelLevelFailure(400)).isFalse();
        assertThat(healthService.isChannelLevelFailure(404)).isFalse();
        assertThat(healthService.isChannelLevelFailure(422)).isFalse();
        assertThat(healthService.isChannelLevelFailure(406)).isFalse();
    }

    @Test
    void recordSuccess_skipsDatabaseWork_whenSelectedChannelIsHealthy() {
        Channel healthy = channel(1L, 1, 0, 0, null);
        doNothing().when(healthService).doRecordSuccess(1L);

        healthService.recordSuccess(healthy);

        verifyNoInteractions(mapper);
        verify(healthService, never()).doRecordSuccess(1L);
    }

    @Test
    void recordSuccess_persistsRecovery_whenSelectedChannelIsNotHealthy() {
        Channel recovering = channel(1L, 2, 3, 1, LocalDateTime.now());
        doNothing().when(healthService).doRecordSuccess(1L);

        healthService.recordSuccess(recovering);

        verify(healthService, timeout(1000)).doRecordSuccess(1L);
    }

    @Test
    void recordSuccess_byIdRemainsImmediateCompatibilityPath() {
        doNothing().when(healthService).doRecordSuccess(1L);

        healthService.recordSuccess(1L);

        verify(healthService, timeout(1000)).doRecordSuccess(1L);
    }

    @Test
    void recordFailure_stillPersistsUpstreamFailure() {
        doNothing().when(healthService).doRecordFailure(1L, 2);

        healthService.recordFailure(1L, 502);

        verify(healthService, timeout(1000)).doRecordFailure(1L, 2);
    }

    @Test
    void recordFailure_skipsWhenCircuitBreakerDisabled() {
        when(settingService.getBool(HealthService.CIRCUIT_BREAKER_ENABLED_KEY, true)).thenReturn(false);
        doNothing().when(healthService).doRecordFailure(1L, 2);

        healthService.recordFailure(1L, 502);

        verify(healthService, never()).doRecordFailure(1L, 2);
        verifyNoInteractions(mapper);
    }

    private Channel channel(Long id, int status, int failCount, int openCount, LocalDateTime lastCheckTime) {
        Channel channel = new Channel();
        channel.setId(id);
        channel.setStatus(status);
        channel.setFailCount(failCount);
        channel.setOpenCount(openCount);
        channel.setLastCheckTime(lastCheckTime);
        return channel;
    }
}
