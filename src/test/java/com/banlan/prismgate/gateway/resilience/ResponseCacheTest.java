package com.banlan.prismgate.gateway.resilience;

import com.banlan.prismgate.core.ir.UnifiedChatRequest;
import com.banlan.prismgate.core.ir.UnifiedChatResponse;
import com.banlan.prismgate.core.ir.UnifiedGenerationConfig;
import com.banlan.prismgate.core.ir.UnifiedTool;
import com.banlan.prismgate.core.ir.UnifiedContent;
import com.banlan.prismgate.core.ir.UnifiedMessage;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;

class ResponseCacheTest {

    @Test
    void evictsLargeResponsesBeforeTheyCanFillTheHeap() {
        ResponseCache cache = new ResponseCache();

        for (int i = 0; i < 40; i++) {
            cache.put("cache-key-" + i, responseWithText("x".repeat(1024 * 1024)));
        }
        cache.cleanUp();

        long retained = IntStream.range(0, 40)
                .filter(i -> cache.get("cache-key-" + i) != null)
                .count();

        assertThat(retained).isBetween(1L, 16L);
    }

    @Test
    void keepsSmallResponsesWithinWeightBudget() {
        ResponseCache cache = new ResponseCache();

        // 远超 32MiB / ~36KiB(每条估算) 的条数, 逼出按权重淘汰
        for (int i = 0; i < 2000; i++) {
            cache.put("small-cache-key-" + i, responseWithText("ok"));
        }
        cache.cleanUp();

        long retained = IntStream.range(0, 2000)
                .filter(i -> cache.get("small-cache-key-" + i) != null)
                .count();

        // 单条估算约 36KiB 固定开销 → 理论上限约 910; 留 Caffeine 窗口余量
        long theoreticalMax = ResponseCache.MAX_CACHE_WEIGHT / (36L * 1024);
        assertThat(retained).isLessThanOrEqualTo(theoreticalMax + 64);
        assertThat(retained).isLessThan(2000L);
    }

    @Test
    void onlyAllowsExplicitDeterministicTextRequests() {
        ResponseCache cache = new ResponseCache();
        UnifiedChatRequest deterministic = UnifiedChatRequest.builder()
                .messages(List.of(UnifiedMessage.builder()
                        .role("user")
                        .contents(List.of(UnifiedContent.builder().type("text").text("hi").build()))
                        .build()))
                .config(UnifiedGenerationConfig.builder().temperature(0D).build())
                .build();

        assertThat(cache.isEligible(deterministic)).isTrue();
        assertThat(cache.isEligible(UnifiedChatRequest.builder()
                .messages(deterministic.getMessages())
                .config(UnifiedGenerationConfig.builder().temperature(0.2D).build())
                .build())).isFalse();
        assertThat(cache.isEligible(UnifiedChatRequest.builder()
                .messages(deterministic.getMessages())
                .config(UnifiedGenerationConfig.builder().temperature(0D).build())
                .tools(List.of(UnifiedTool.builder().name("weather").build()))
                .build())).isFalse();
    }

    @Test
    void rejectsImagesAndToolChoicesEvenWhenTemperatureIsZero() {
        ResponseCache cache = new ResponseCache();
        UnifiedChatRequest image = UnifiedChatRequest.builder()
                .messages(List.of(UnifiedMessage.builder()
                        .contents(List.of(UnifiedContent.builder()
                                .type("image_url").imageUrl("https://example.com/a.png").build()))
                        .build()))
                .config(UnifiedGenerationConfig.builder().temperature(0D).build())
                .build();
        UnifiedChatRequest toolChoice = UnifiedChatRequest.builder()
                .config(UnifiedGenerationConfig.builder().temperature(0D).build())
                .toolChoice("required")
                .build();

        assertThat(cache.isEligible(image)).isFalse();
        assertThat(cache.isEligible(toolChoice)).isFalse();
    }

    private UnifiedChatResponse responseWithText(String text) {
        UnifiedContent content = UnifiedContent.builder().type("text").text(text).build();
        UnifiedMessage message = UnifiedMessage.builder()
                .role("assistant")
                .contents(List.of(content))
                .build();
        return UnifiedChatResponse.builder().message(message).finishReason("stop").build();
    }
}
