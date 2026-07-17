package com.banlan.llmgateway.core.router;

import com.banlan.llmgateway.admin.dto.SelectedChannel;

import java.util.List;

/**
 * 负载均衡策略：从候选渠道中按优先级+权重排序。
 * 实现见 RoundRobinStrategy / WeightedStrategy，配置 gateway.load-balance.strategy 切换。
 */
public interface LoadBalanceStrategy {

    /**
     * 排序候选渠道：优先级分组（低值=高优先）+ 组内按策略排序。
     * 返回有序列表：列表头部是首选 channel，ChatService 失败时按顺序 failover。
     */
    List<SelectedChannel> order(List<SelectedChannel> candidates, String gatewayModel);

    /**
     * 取首选 channel（向后兼容，等价于 order(candidates, model).get(0)）。
     */
    default SelectedChannel select(List<SelectedChannel> candidates, String gatewayModel) {
        if (candidates == null || candidates.isEmpty()) return null;
        return order(candidates, gatewayModel).get(0);
    }
}
