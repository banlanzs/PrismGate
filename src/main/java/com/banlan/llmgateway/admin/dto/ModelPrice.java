package com.banlan.llmgateway.admin.dto;

/** models.dev 服务商模型目录中的价格信息，单位为美元/百万 Token。 */
public record ModelPrice(
        String providerId,
        String providerName,
        String modelId,
        String modelName,
        Double input,
        Double output,
        Double cacheRead,
        Double cacheWrite,
        Integer contextLimit
) {
}
