package com.banlan.llmgateway.core.ir;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * 统一 token 用量。
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class UnifiedUsage {
    private Integer promptTokens;
    private Integer completionTokens;
    private Integer totalTokens;
    private Integer cacheReadTokens;
    private Integer cacheWriteTokens;
}
