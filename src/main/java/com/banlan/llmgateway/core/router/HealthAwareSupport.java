package com.banlan.llmgateway.core.router;

import com.banlan.llmgateway.admin.dto.SelectedChannel;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * 成功率加权辅助：有效优先级 = basePriority + 失败率惩罚（数值小=更优先，与 channel.priority 同向）。
 * 惩罚 = (1 - successRate) * penaltyWeight * confidence，confidence = min(1, samples / minSamples)。
 */
@Component
public class HealthAwareSupport {

    private final ChannelMetricsService metrics;
    private final boolean enabled;
    private final double penaltyWeight;
    private final int minSamples;

    public HealthAwareSupport(ChannelMetricsService metrics,
                              @Value("${gateway.load-balance.health-aware:true}") boolean enabled,
                              @Value("${gateway.load-balance.health-penalty-weight:10}") double penaltyWeight,
                              @Value("${gateway.load-balance.health-min-samples:20}") int minSamples) {
        this.metrics = metrics;
        this.enabled = enabled;
        this.penaltyWeight = penaltyWeight;
        this.minSamples = Math.max(1, minSamples);
    }

    public boolean enabled() {
        return enabled;
    }

    public int basePriority(SelectedChannel c) {
        Integer p = c.channel().getPriority();
        return p == null ? 0 : p;
    }

    /** 有效优先级（越小越优先）。关闭 health-aware 时等于 basePriority。 */
    public double effectivePriority(SelectedChannel c) {
        int base = basePriority(c);
        if (!enabled || metrics == null) return base;
        Long id = c.channel().getId();
        double rate = metrics.successRate(id);
        long samples = metrics.sampleCount(id);
        double confidence = Math.min(1.0, (double) samples / minSamples);
        double penalty = (1.0 - rate) * penaltyWeight * confidence;
        return base + penalty;
    }

    /** 用于分组的 bucket（*10 保留一位小数）。 */
    public long priorityBucket(SelectedChannel c) {
        return Math.round(effectivePriority(c) * 10.0);
    }

    /** 健康感知权重：weight * successRate，至少 1。 */
    public int effectiveWeight(SelectedChannel c) {
        int w = c.channel().getWeight() == null || c.channel().getWeight() <= 0
                ? 1 : c.channel().getWeight();
        if (!enabled || metrics == null) return w;
        double rate = metrics.successRate(c.channel().getId());
        return Math.max(1, (int) Math.round(w * Math.max(0.05, rate)));
    }
}
