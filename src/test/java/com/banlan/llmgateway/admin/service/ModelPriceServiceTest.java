package com.banlan.llmgateway.admin.service;

import com.banlan.llmgateway.core.service.OfficialModelPricing;
import com.banlan.llmgateway.admin.dto.ModelPrice;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class ModelPriceServiceTest {
    private final ObjectMapper objectMapper = new ObjectMapper();

    @Test
    void calculatesDeepSeekRequestUsingOfficialPriceInsteadOfChannelPrice() {
        BigDecimal cost = OfficialModelPricing.calculate("deepseek-chat", 1_000_000L, 500_000L, 200_000L, null);

        assertThat(cost).isEqualByComparingTo("0.252560000");
        assertThat(OfficialModelPricing.find("deepseek-chat").orElseThrow().providerName()).isEqualTo("DeepSeek");
    }

    @Test
    void calculatesLongCatUsingItsOfficialPrice() {
        BigDecimal cost = OfficialModelPricing.calculate("LongCat-2.0", 10L, 1L, 0L, 0L);

        assertThat(cost).isEqualByComparingTo("0.000010450");
    }

    @Test
    void prefersOriginalUpstreamModelOverGatewayAlias() {
        BigDecimal cost = OfficialModelPricing.calculate("unpriced-gateway-alias", "LongCat-2.0", 10L, 1L, 0L, 0L);

        assertThat(cost).isEqualByComparingTo("0.000010450");
    }

    @Test
    void retainsModelsWithoutPublishedPriceFromModelsDevCatalog() throws Exception {
        List<ModelPrice> prices = ModelPriceService.parseCatalog(objectMapper.readTree("""
                {"provider": {"name": "Provider", "models": {
                  "priced": {"name": "Priced", "cost": {"input": 1, "output": 2}},
                  "unpriced": {"name": "Unpriced"}
                }}}
                """));

        assertThat(prices).extracting(ModelPrice::modelId).containsExactly("priced", "unpriced");
        assertThat(prices.get(1).input()).isNull();
    }

    @Test
    void leavesUnknownModelUnpriced() {
        assertThat(OfficialModelPricing.calculate("third-party-model", 100L, 20L, null, null)).isNull();
    }
}
