package com.banlan.llmgateway.core.router;

import com.banlan.llmgateway.admin.dto.SelectedChannel;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

/**
 * 延迟优先：有效优先级优先，同级按平均延迟升序（无样本靠前探索），再 inflight。
 * gateway.load-balance.strategy=latency
 */
@Component
@ConditionalOnProperty(prefix = "gateway.load-balance", name = "strategy", havingValue = "latency")
public class LatencyPreferStrategy implements LoadBalanceStrategy {

    private final ChannelMetricsService metrics;
    private final HealthAwareSupport health;

    public LatencyPreferStrategy(ChannelMetricsService metrics, HealthAwareSupport health) {
        this.metrics = metrics;
        this.health = health;
    }

    @Override
    public List<SelectedChannel> order(List<SelectedChannel> candidates, String gatewayModel) {
        if (candidates == null || candidates.isEmpty()) return new ArrayList<>();
        List<SelectedChannel> ordered = new ArrayList<>(candidates);
        ordered.sort(Comparator
                .comparingDouble(health::effectivePriority)
                .thenComparingLong(c -> {
                    long lat = metrics.avgLatencyMs(c.channel().getId());
                    // 无样本：略优先探索（0），有样本按延迟
                    return lat < 0 ? 0L : lat;
                })
                .thenComparingInt(c -> metrics.inflight(c.channel().getId()))
                .thenComparing(c -> c.channel().getId() == null ? 0L : c.channel().getId()));
        return ordered;
    }
}
