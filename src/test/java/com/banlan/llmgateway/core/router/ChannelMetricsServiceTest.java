package com.banlan.llmgateway.core.router;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.byLessThan;

class ChannelMetricsServiceTest {

    private final ChannelMetricsService metrics = new ChannelMetricsService();

    @Test
    void newChannel_successRateOne() {
        assertThat(metrics.successRate(99L)).isEqualTo(1.0);
        assertThat(metrics.avgLatencyMs(99L)).isEqualTo(-1);
        assertThat(metrics.inflight(99L)).isZero();
    }

    @Test
    void successAndFailure_ewmaRatesAndLatency() {
        // EWMA α=0.2 (latency), α=0.1 (success)
        // 首个样本直接设值，不做平滑
        metrics.recordSuccess(1L, 100);
        metrics.recordSuccess(1L, 300);
        metrics.recordFailure(1L, 50);

        assertThat(metrics.sampleCount(1L)).isEqualTo(3);
        // EWMA 成功率: 首succ→1.0, 续succ→0.1*1+0.9*1.0=1.0, fail→0.1*0+0.9*1.0=0.9
        assertThat(metrics.successRate(1L)).isCloseTo(0.9, byLessThan(0.01));
        // EWMA 延迟: 100→0.2*300+0.8*100=140→0.2*50+0.8*140=122
        assertThat(metrics.avgLatencyMs(1L)).isEqualTo(122);
    }

    @Test
    void ttft_tracking() {
        metrics.recordSuccess(3L, 500, 80);
        assertThat(metrics.ewmaTtftMs(3L)).isEqualTo(80);
        // 流式也更新总延迟
        assertThat(metrics.ewmaLatencyMs(3L)).isEqualTo(500);
    }

    @Test
    void errorCategory_counting() {
        metrics.recordFailure(4L, 100, 1); // 429
        metrics.recordFailure(4L, 200, 1);
        metrics.recordFailure(4L, 50, 2);  // 5xx
        metrics.recordFailure(4L, 10, 3);  // auth

        assertThat(metrics.rateLimit429Count(4L)).isEqualTo(2);
        assertThat(metrics.server5xxCount(4L)).isEqualTo(1);
        assertThat(metrics.authErrorCount(4L)).isEqualTo(1);
        assertThat(metrics.sampleCount(4L)).isEqualTo(4);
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
