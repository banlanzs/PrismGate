package com.banlan.llmgateway.core.ir;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * 统一工具定义。inputSchema 为 JSON Schema（对象）。
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class UnifiedTool {
    private String name;
    private String description;
    private Object inputSchema;
}
