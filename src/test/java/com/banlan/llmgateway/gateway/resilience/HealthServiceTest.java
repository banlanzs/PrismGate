package com.banlan.llmgateway.gateway.resilience;

import com.banlan.llmgateway.infra.mapper.ChannelMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

class HealthServiceTest {

    private HealthService healthService;

    @BeforeEach
    void setUp() {
        healthService = new HealthService(mock(ChannelMapper.class));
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
}
