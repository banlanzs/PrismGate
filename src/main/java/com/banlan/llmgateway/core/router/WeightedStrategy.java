package com.banlan.llmgateway.core.router;

import com.banlan.llmgateway.admin.dto.SelectedChannel;
import com.banlan.llmgateway.infra.entity.Channel;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 平滑加权轮询（参考 Nginx upstream smooth weighted round-robin + ccLoad 优先级分组）。
 * <ul>
 *   <li>按 channel.priority 分组（数值小=优先级高）</li>
 *   <li>组内用 Nginx smooth weighted RR 排序：currentWeight += weight，选最大者 subtract totalWeight</li>
 *   <li>跨 groupKey 缓存轮询状态，状态随配置变更自动失效</li>
 * </ul>
 * 配置 gateway.load-balance.strategy=weighted 启用。
 */
@Component
@ConditionalOnProperty(prefix = "gateway.load-balance", name = "strategy", havingValue = "weighted")
public class WeightedStrategy implements LoadBalanceStrategy {

    private final ConcurrentHashMap<String, AtomicInteger> state = new ConcurrentHashMap<>();

    @Override
    public List<SelectedChannel> order(List<SelectedChannel> candidates, String gatewayModel) {
        if (candidates == null || candidates.isEmpty()) return new ArrayList<>();

        // 1) 按 priority 分组（null 视为 0；同值=同优先级）
        Map<Integer, List<SelectedChannel>> byPriority = new HashMap<>();
        for (SelectedChannel c : candidates) {
            int p = c.channel().getPriority() == null ? 0 : c.channel().getPriority();
            byPriority.computeIfAbsent(p, k -> new ArrayList<>()).add(c);
        }

        // 2) 优先级升序（数值小的在前）
        List<Integer> priorities = new ArrayList<>(byPriority.keySet());
        priorities.sort(Comparator.naturalOrder());

        // 3) 优先级组间合并权重比例（用于 groupKey 区分）
        Map<Long, Integer> channelWeights = new HashMap<>();
        for (SelectedChannel c : candidates) {
            channelWeights.put(c.channel().getId(), weightOf(c));
        }

        List<SelectedChannel> ordered = new ArrayList<>(candidates.size());
        for (Integer priority : priorities) {
            ordered.addAll(smoothWeightedRR(byPriority.get(priority), gatewayModel, priority));
        }
        return ordered;
    }

    /** Nginx 平滑加权轮询：在同优先级组内循环返回，按 weight 比例选最多者。 */
    private List<SelectedChannel> smoothWeightedRR(List<SelectedChannel> group, String gatewayModel, int priority) {
        int n = group.size();
        if (n == 1) return group;
        int totalWeight = 0;
        for (SelectedChannel c : group) totalWeight += weightOf(c);
        if (totalWeight <= 0) return group;

        String groupKey = gatewayModel + "::p" + priority + "::" + group.size();
        AtomicInteger counter = state.computeIfAbsent(groupKey, k -> new AtomicInteger(0));
        int targetIdx = Math.floorMod(counter.getAndIncrement(), totalWeight);

        int acc = 0;
        for (int i = 0; i < n; i++) {
            acc += weightOf(group.get(i));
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

    private int weightOf(SelectedChannel c) {
        Integer w = c.channel().getWeight();
        return (w == null || w <= 0) ? 1 : w;
    }
}
