package com.banlan.llmgateway.core.router;

import com.banlan.llmgateway.admin.dto.SelectedChannel;
import com.banlan.llmgateway.infra.entity.Channel;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class HealthAwareSupportTest {

    @Test
    void unhealthyChannel_getsWorseEffectivePriority() {
        ChannelMetricsService metrics = new ChannelMetricsService();
        HealthAwareSupport health = new HealthAwareSupport(metrics, true, 10, 10);
        for (int i = 0; i < 10; i++) metrics.recordFailure(1L, 10);
        for (int i = 0; i < 10; i++) metrics.recordSuccess(2L, 10);

        SelectedChannel bad = sc(1, 0);
        SelectedChannel good = sc(2, 0);
        assertThat(health.effectivePriority(bad)).isGreaterThan(health.effectivePriority(good));
        assertThat(health.effectiveWeight(bad)).isLessThan(health.effectiveWeight(good));
    }

    @Test
    void disabled_noPenalty() {
        ChannelMetricsService metrics = new ChannelMetricsService();
        HealthAwareSupport health = new HealthAwareSupport(metrics, false, 10, 10);
        for (int i = 0; i < 20; i++) metrics.recordFailure(1L, 10);
        SelectedChannel bad = sc(1, 3);
        assertThat(health.effectivePriority(bad)).isEqualTo(3.0);
        assertThat(health.effectiveWeight(bad)).isEqualTo(5);
    }

    private SelectedChannel sc(long id, int priority) {
        Channel ch = new Channel();
        ch.setId(id);
        ch.setPriority(priority);
        ch.setWeight(5);
        return new SelectedChannel(ch, "m");
    }
}
