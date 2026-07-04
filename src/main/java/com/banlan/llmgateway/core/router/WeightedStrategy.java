package com.banlan.llmgateway.core.router;

import com.banlan.llmgateway.admin.dto.SelectedChannel;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.concurrent.ThreadLocalRandom;

/**
 * 加权随机策略：按 channel.weight 做随机落点。weight 为 null/<=0 当 1。
 * 配置 gateway.load-balance.strategy=weighted 启用。
 */
@Component
@ConditionalOnProperty(prefix = "gateway.load-balance", name = "strategy", havingValue = "weighted")
public class WeightedStrategy implements LoadBalanceStrategy {

    @Override
    public SelectedChannel select(List<SelectedChannel> candidates, String gatewayModel) {
        if (candidates == null || candidates.isEmpty()) {
            return null;
        }
        int total = 0;
        for (SelectedChannel c : candidates) {
            total += weightOf(c);
        }
        if (total <= 0) {
            return candidates.get(0);
        }
        int r = ThreadLocalRandom.current().nextInt(total);
        int acc = 0;
        for (SelectedChannel c : candidates) {
            acc += weightOf(c);
            if (r < acc) {
                return c;
            }
        }
        return candidates.get(candidates.size() - 1);
    }

    private int weightOf(SelectedChannel c) {
        Integer w = c.channel().getWeight();
        return (w == null || w <= 0) ? 1 : w;
    }
}
