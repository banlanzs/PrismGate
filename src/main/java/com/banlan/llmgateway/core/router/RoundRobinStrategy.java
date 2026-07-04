package com.banlan.llmgateway.core.router;

import com.banlan.llmgateway.admin.dto.SelectedChannel;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 轮询策略：每个 gatewayModel 维护一个 AtomicInteger 计数器，对候选数取模。
 * 默认启用（matchIfMissing=true）。线程安全靠 ConcurrentHashMap + AtomicInteger。
 */
@Component
@ConditionalOnProperty(prefix = "gateway.load-balance", name = "strategy",
        havingValue = "round_robin", matchIfMissing = true)
public class RoundRobinStrategy implements LoadBalanceStrategy {

    private final ConcurrentHashMap<String, AtomicInteger> counters = new ConcurrentHashMap<>();

    @Override
    public SelectedChannel select(List<SelectedChannel> candidates, String gatewayModel) {
        if (candidates == null || candidates.isEmpty()) {
            return null;
        }
        AtomicInteger counter = counters.computeIfAbsent(gatewayModel, k -> new AtomicInteger(0));
        // floorMod 避免 getAndIncrement 溢出成负数时取模为负
        int idx = Math.floorMod(counter.getAndIncrement(), candidates.size());
        return candidates.get(idx);
    }
}
