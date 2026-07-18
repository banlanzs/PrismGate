package com.banlan.llmgateway.core.router;

import com.banlan.llmgateway.admin.dto.SelectedChannel;

import java.util.List;

/**
 * 负载均衡策略：从候选渠道中按有效优先级 + 策略规则排序。
 * 实现：round_robin / weighted / least_used / latency，配置 gateway.load-balance.strategy 切换。
 * 可选 health-aware（成功率惩罚）、distributed（Redis 轮询计数）。
 */
public interface LoadBalanceStrategy {

    /**
     * 排序候选渠道：有效优先级（低值=高优先）+ 组内按策略排序。
     * 返回有序列表：列表头部是首选 channel，ChatService 失败时按顺序 failover（含流式建连失败）。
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
