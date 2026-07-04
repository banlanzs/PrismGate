package com.banlan.llmgateway.core.ir;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.List;

/**
 * 统一消息。role: system/user/assistant/tool。内容统一成 content block 列表。
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class UnifiedMessage {
    private String role;
    private List<UnifiedContent> contents;
}
