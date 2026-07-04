package com.banlan.llmgateway.core.router;

import com.banlan.llmgateway.admin.dto.SelectedChannel;

import java.util.List;

/**
 * 负载均衡策略：从候选渠道中选一个。
 * 实现见 RoundRobinStrategy / WeightedStrategy，配置 gateway.load-balance.strategy 切换。
 */
public interface LoadBalanceStrategy {
    SelectedChannel select(List<SelectedChannel> candidates, String gatewayModel);
}
