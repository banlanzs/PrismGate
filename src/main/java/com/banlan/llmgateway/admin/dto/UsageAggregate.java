package com.banlan.llmgateway.admin.dto;

import lombok.Data;

/**
 * 用量聚合统计 (按 model 或 channel 聚合).
 */
@Data
public class UsageAggregate {
    private String groupKey;        // gateway_model 或 channel_id (字符串)
    private Long requestCount;
    private Long totalPromptTokens;
    private Long totalCompletionTokens;
    private Long totalTokens;
    private Long successCount;      // status=1 的数量
    private Double successRate;     // successCount / requestCount
    private Long avgLatencyMs;

    public UsageAggregate() {}

    public UsageAggregate(String groupKey, Long requestCount, Long totalPromptTokens,
                          Long totalCompletionTokens, Long totalTokens,
                          Long successCount, Long avgLatencyMs) {
        this.groupKey = groupKey;
        this.requestCount = requestCount;
        this.totalPromptTokens = totalPromptTokens;
        this.totalCompletionTokens = totalCompletionTokens;
        this.totalTokens = totalTokens;
        this.successCount = successCount;
        this.successRate = requestCount == null || requestCount == 0 ? 0.0
                : (double) successCount / requestCount;
        this.avgLatencyMs = avgLatencyMs;
    }
}
