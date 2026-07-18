package com.banlan.llmgateway.admin.service;

import com.banlan.llmgateway.admin.dto.ModelPrice;
import com.banlan.llmgateway.core.service.OfficialModelPricing;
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
    void loadsOfficialProviderPricesFromOutputCatalog() {
        assertThat(OfficialModelPricing.find("qwen3.6-35b-a3b").orElseThrow().providerName()).isEqualTo("Alibaba");
        assertThat(OfficialModelPricing.find("kimi-k2.7-code").orElseThrow().output()).isEqualTo(4.0);
        assertThat(OfficialModelPricing.find("glm-5.2").orElseThrow().cacheRead()).isEqualTo(0.26);
        assertThat(OfficialModelPricing.find("MiniMax-M2.5").orElseThrow().cacheWrite()).isEqualTo(0.375);
    }

    @Test
    void leavesUnknownModelUnpriced() {
        assertThat(OfficialModelPricing.calculate("third-party-model", 100L, 20L, null, null)).isNull();
    }

    @Test
    void matchesVendorPrefixedUpstreamIds() {
        assertThat(OfficialModelPricing.find("deepseek/deepseek-v4-pro")).isPresent();
        assertThat(OfficialModelPricing.find("minimax/minimax-m3")).isPresent();
        assertThat(OfficialModelPricing.find("z-ai/glm-5.2")).isPresent();
        assertThat(OfficialModelPricing.calculate("gw", "deepseek/deepseek-v4-pro", 1_000_000L, 0L, null, null))
                .isEqualByComparingTo("0.435000000");
    }

    @Test
    void nullTokensMeansUnpricedEvenIfModelKnown() {
        assertThat(OfficialModelPricing.calculate("gpt-4o-mini", null, null, null, null)).isNull();
        assertThat(OfficialModelPricing.calculate("alias", "gpt-4o-mini", null, null, null, null)).isNull();
    }

    @Test
    void coversOutputTxtVariants() {
        assertThat(OfficialModelPricing.find("mimo-v2.5-free")).isPresent();
        assertThat(OfficialModelPricing.find("claude-opus-4-6-thinking")).isPresent();
        assertThat(OfficialModelPricing.find("grok-4.3-fast")).isPresent();
        assertThat(OfficialModelPricing.find("claude-3-5-sonnet")).isPresent();
    }
}
