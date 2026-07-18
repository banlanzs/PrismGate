package com.banlan.llmgateway.core.router;

import com.banlan.llmgateway.admin.dto.SelectedChannel;
import com.banlan.llmgateway.infra.entity.Channel;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class LeastUsedAndLatencyStrategyTest {

    private ChannelMetricsService metrics;
    private HealthAwareSupport health;
    private LeastUsedStrategy leastUsed;
    private LatencyPreferStrategy latency;

    @BeforeEach
    void setUp() {
        metrics = new ChannelMetricsService();
        health = new HealthAwareSupport(metrics, false, 10, 20);
        leastUsed = new LeastUsedStrategy(metrics, health);
        latency = new LatencyPreferStrategy(metrics, health);
    }

    private SelectedChannel sc(long id, int priority) {
        Channel ch = new Channel();
        ch.setId(id);
        ch.setPriority(priority);
        ch.setWeight(1);
        ch.setStatus(1);
        return new SelectedChannel(ch, "m");
    }

    @Test
    void leastUsed_prefersLowerInflight() {
        SelectedChannel a = sc(1, 0);
        SelectedChannel b = sc(2, 0);
        metrics.acquire(1L);
        metrics.acquire(1L);
        metrics.acquire(2L);
        assertThat(leastUsed.order(List.of(a, b), "m").get(0).channel().getId()).isEqualTo(2L);
    }

    @Test
    void latency_prefersLowerAvgLatency() {
        SelectedChannel a = sc(1, 0);
        SelectedChannel b = sc(2, 0);
        metrics.recordSuccess(1L, 500);
        metrics.recordSuccess(2L, 50);
        assertThat(latency.order(List.of(a, b), "m").get(0).channel().getId()).isEqualTo(2L);
    }

    @Test
    void priorityStillWins_overInflight() {
        SelectedChannel high = sc(1, 0);
        SelectedChannel low = sc(2, 1);
        metrics.acquire(1L);
        metrics.acquire(1L);
        // priority 0 still first even with more inflight
        assertThat(leastUsed.order(List.of(low, high), "m").get(0).channel().getId()).isEqualTo(1L);
    }
}
