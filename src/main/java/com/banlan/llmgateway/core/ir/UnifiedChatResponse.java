package com.banlan.llmgateway.core.ir;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * 统一聊天响应（IR）。上游响应 decode 后变成此结构。
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class UnifiedChatResponse {
    private UnifiedMessage message;
    private String finishReason;              // stop/length/tool_calls/safety
    private UnifiedUsage usage;
}
