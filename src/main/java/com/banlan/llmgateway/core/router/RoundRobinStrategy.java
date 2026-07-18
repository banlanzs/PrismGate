package com.banlan.llmgateway.core.router;

import com.banlan.llmgateway.admin.dto.SelectedChannel;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * 轮询策略：有效优先级分组 + 组内 Round-Robin（计数可 Redis 分布式）。
 * 默认启用（matchIfMissing=true）。
 */
@Component
@ConditionalOnProperty(prefix = "gateway.load-balance", name = "strategy",
        havingValue = "round_robin", matchIfMissing = true)
public class RoundRobinStrategy implements LoadBalanceStrategy {

    private final LoadBalanceCounter counter;
    private final HealthAwareSupport health;

    public RoundRobinStrategy(LoadBalanceCounter counter, HealthAwareSupport health) {
        this.counter = counter;
        this.health = health;
    }

    /** 单测用：本地计数 + 关闭健康加权。 */
    public RoundRobinStrategy() {
        this.counter = new LoadBalanceCounter(null, false);
        this.health = new HealthAwareSupport(new ChannelMetricsService(), false, 10, 20);
    }

    @Override
    public List<SelectedChannel> order(List<SelectedChannel> candidates, String gatewayModel) {
        if (candidates == null || candidates.isEmpty()) return new ArrayList<>();

        Map<Long, List<SelectedChannel>> byBucket = new LinkedHashMap<>();
        List<SelectedChannel> sorted = new ArrayList<>(candidates);
        sorted.sort(Comparator.comparingDouble(health::effectivePriority)
                .thenComparing(c -> c.channel().getId() == null ? 0L : c.channel().getId()));
        for (SelectedChannel c : sorted) {
            byBucket.computeIfAbsent(health.priorityBucket(c), k -> new ArrayList<>()).add(c);
        }

        List<Long> buckets = new ArrayList<>(byBucket.keySet());
        buckets.sort(Comparator.naturalOrder());

        List<SelectedChannel> ordered = new ArrayList<>(candidates.size());
        for (Long bucket : buckets) {
            ordered.addAll(roundRobin(byBucket.get(bucket), gatewayModel, bucket));
        }
        return ordered;
    }

    private List<SelectedChannel> roundRobin(List<SelectedChannel> group, String gatewayModel, long bucket) {
        int n = group.size();
        if (n == 1) return group;
        String groupKey = gatewayModel + "::p" + bucket;
        int idx = Math.floorMod(counter.next(groupKey), n);
        List<SelectedChannel> result = new ArrayList<>(n);
        result.add(group.get(idx));
        for (int i = 0; i < n; i++) {
            if (i != idx) result.add(group.get(i));
        }
        return result;
    }
}
