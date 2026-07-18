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
 * 加权轮询：有效优先级分组 + 组内按 effectiveWeight 比例抽首位。
 * 配置 gateway.load-balance.strategy=weighted 启用。
 */
@Component
@ConditionalOnProperty(prefix = "gateway.load-balance", name = "strategy", havingValue = "weighted")
public class WeightedStrategy implements LoadBalanceStrategy {

    private final LoadBalanceCounter counter;
    private final HealthAwareSupport health;

    public WeightedStrategy(LoadBalanceCounter counter, HealthAwareSupport health) {
        this.counter = counter;
        this.health = health;
    }

    /** 单测用。 */
    public WeightedStrategy() {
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
            ordered.addAll(weightedRR(byBucket.get(bucket), gatewayModel, bucket));
        }
        return ordered;
    }

    private List<SelectedChannel> weightedRR(List<SelectedChannel> group, String gatewayModel, long bucket) {
        int n = group.size();
        if (n == 1) return group;
        int totalWeight = 0;
        int[] weights = new int[n];
        for (int i = 0; i < n; i++) {
            weights[i] = health.effectiveWeight(group.get(i));
            totalWeight += weights[i];
        }
        if (totalWeight <= 0) return group;

        String groupKey = gatewayModel + "::p" + bucket + "::w" + totalWeight + "::n" + n;
        int targetIdx = Math.floorMod(counter.next(groupKey), totalWeight);

        int acc = 0;
        for (int i = 0; i < n; i++) {
            acc += weights[i];
            if (targetIdx < acc) {
                List<SelectedChannel> result = new ArrayList<>(n);
                result.add(group.get(i));
                for (int j = 0; j < n; j++) {
                    if (j != i) result.add(group.get(j));
                }
                return result;
            }
        }
        return group;
    }
}
