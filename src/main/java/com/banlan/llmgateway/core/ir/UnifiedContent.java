package com.banlan.llmgateway.core.ir;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * 统一内容块。type 决定哪个字段有效：
 * text → text；image_url → imageUrl；tool_use → toolCallId/toolName/toolInput；tool_result → toolCallId/toolInput。
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class UnifiedContent {
    private String type;          // text / image_url / tool_use / tool_result
    private String text;
    private String imageUrl;
    private String toolCallId;
    private String toolName;
    private Object toolInput;     // JSON 任意结构（OpenAI 是字符串需二次解析，另两者是对象）
}
