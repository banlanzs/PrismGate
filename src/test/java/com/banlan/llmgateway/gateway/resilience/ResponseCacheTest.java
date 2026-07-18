package com.banlan.llmgateway.gateway.resilience;

import com.banlan.llmgateway.core.ir.UnifiedChatResponse;
import com.banlan.llmgateway.core.ir.UnifiedContent;
import com.banlan.llmgateway.core.ir.UnifiedMessage;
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

        long retained = IntStream.range(0, 40)
                .filter(i -> cache.get("cache-key-" + i) != null)
                .count();

        assertThat(retained).isBetween(1L, 16L);
    }

    @Test
    void keepsThePreviousEntryCountBoundForSmallResponses() {
        ResponseCache cache = new ResponseCache();

        for (int i = 0; i < 1100; i++) {
            cache.put("small-cache-key-" + i, responseWithText("ok"));
        }

        long retained = IntStream.range(0, 1100)
                .filter(i -> cache.get("small-cache-key-" + i) != null)
                .count();

        assertThat(retained).isLessThanOrEqualTo(1000);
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
