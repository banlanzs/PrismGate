package com.banlan.prismgate.admin.dto;

import lombok.Data;

import java.math.BigDecimal;
import java.time.LocalDateTime;

/** SQL 聚合摘要（避免全量 selectList 进堆）. */
@Data
public class UsageLogSummary {
    private BigDecimal totalCost;
    private Long successCount;
    private Long failedCount;
    private Double avgLatencyMs;
    private Long requestCount;
    private Long promptTokens;
    private Long completionTokens;
    private Long totalTokens;
    /** range=all 时用于估算 avgRpm 的最早时间 */
    private LocalDateTime earliestAt;
}
