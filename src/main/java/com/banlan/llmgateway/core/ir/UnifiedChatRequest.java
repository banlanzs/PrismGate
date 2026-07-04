package com.banlan.llmgateway.core.ir;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.List;

/**
 * 统一聊天请求（IR）。三协议入口 decode 后都变成此结构。
 * W1 阶段0 仅定义不参与转换；W3 起作为 decode→encode 中介。
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class UnifiedChatRequest {
    private String model;                     // 抽象 model ID
    private List<UnifiedMessage> messages;
    private UnifiedGenerationConfig config;   // temperature/max_tokens/top_p/stop
    private List<UnifiedTool> tools;          // 工具定义
    private String toolChoice;                // auto/none/required/specific
    private boolean stream;
}
