package com.banlan.llmgateway.core.router;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class ChannelMetricsServiceTest {

    private final ChannelMetricsService metrics = new ChannelMetricsService();

    @Test
    void newChannel_successRateOne() {
        assertThat(metrics.successRate(99L)).isEqualTo(1.0);
        assertThat(metrics.avgLatencyMs(99L)).isEqualTo(-1);
        assertThat(metrics.inflight(99L)).isZero();
    }

    @Test
    void successAndFailure_ratesAndLatency() {
        metrics.recordSuccess(1L, 100);
        metrics.recordSuccess(1L, 300);
        metrics.recordFailure(1L, 50);
        assertThat(metrics.sampleCount(1L)).isEqualTo(3);
        assertThat(metrics.successRate(1L)).isEqualTo(2.0 / 3.0);
        assertThat(metrics.avgLatencyMs(1L)).isEqualTo(150);
    }

    @Test
    void inflight_acquireRelease() {
        metrics.acquire(2L);
        metrics.acquire(2L);
        assertThat(metrics.inflight(2L)).isEqualTo(2);
        metrics.release(2L);
        assertThat(metrics.inflight(2L)).isEqualTo(1);
        metrics.release(2L);
        metrics.release(2L);
        assertThat(metrics.inflight(2L)).isZero();
    }
}
