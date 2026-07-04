package com.banlan.llmgateway.core.ir;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.List;

/**
 * 统一生成参数。对应三协议的 temperature/max_tokens/top_p/stop 等。
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class UnifiedGenerationConfig {
    private Double temperature;
    private Integer maxTokens;
    private Double topP;
    private List<String> stop;
}
