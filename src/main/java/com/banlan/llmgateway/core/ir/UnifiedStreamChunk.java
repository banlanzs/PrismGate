package com.banlan.llmgateway.core.ir;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * 统一流式 chunk（IR）。上游 SSE decode 后的增量单元。
 * 通常仅最后一个 chunk 携带 usage 与 finishReason。
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class UnifiedStreamChunk {
    private String deltaRole;
    private String deltaText;                 // 增量文本
    private UnifiedContent toolUseDelta;      // 工具调用增量
    private String finishReason;
    private UnifiedUsage usage;
}
