package com.banlan.llmgateway.core.router;

import com.banlan.llmgateway.admin.dto.SelectedChannel;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 轮询策略：按 priority 分组 + 组内 Round-Robin。
 * 默认启用（matchIfMissing=true）。线程安全靠 ConcurrentHashMap + AtomicInteger。
 */
@Component
@ConditionalOnProperty(prefix = "gateway.load-balance", name = "strategy",
        havingValue = "round_robin", matchIfMissing = true)
public class RoundRobinStrategy implements LoadBalanceStrategy {

    private final ConcurrentHashMap<String, AtomicInteger> counters = new ConcurrentHashMap<>();

    @Override
    public List<SelectedChannel> order(List<SelectedChannel> candidates, String gatewayModel) {
        if (candidates == null || candidates.isEmpty()) return new ArrayList<>();

        // 1) 按 priority 分组
        Map<Integer, List<SelectedChannel>> byPriority = new HashMap<>();
        for (SelectedChannel c : candidates) {
            int p = c.channel().getPriority() == null ? 0 : c.channel().getPriority();
            byPriority.computeIfAbsent(p, k -> new ArrayList<>()).add(c);
        }

        // 2) 优先级升序
        List<Integer> priorities = new ArrayList<>(byPriority.keySet());
        priorities.sort(Comparator.naturalOrder());

        List<SelectedChannel> ordered = new ArrayList<>(candidates.size());
        for (Integer priority : priorities) {
            ordered.addAll(roundRobin(byPriority.get(priority), gatewayModel, priority));
        }
        return ordered;
    }

    private List<SelectedChannel> roundRobin(List<SelectedChannel> group, String gatewayModel, int priority) {
        int n = group.size();
        if (n == 1) return group;
        String groupKey = gatewayModel + "::p" + priority;
        AtomicInteger counter = counters.computeIfAbsent(groupKey, k -> new AtomicInteger(0));
        int idx = Math.floorMod(counter.getAndIncrement(), n);
        List<SelectedChannel> result = new ArrayList<>(n);
        result.add(group.get(idx));
        for (int i = 0; i < n; i++) {
            if (i != idx) result.add(group.get(i));
        }
        return result;
    }
}
