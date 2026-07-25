package com.banlan.prismgate.gateway.resilience;

import com.banlan.prismgate.core.ir.UnifiedChatRequest;
import com.banlan.prismgate.core.ir.UnifiedContent;
import com.banlan.prismgate.core.ir.UnifiedMessage;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class CacheKeyBuilderTest {

    private final CacheKeyBuilder builder = new CacheKeyBuilder();

    @Test
    void changesKeyWhenImageUrlChanges() {
        String first = keyFor(UnifiedContent.builder()
                .type("image_url")
                .imageUrl("https://example.com/first.png")
                .build(), "auto");
        String second = keyFor(UnifiedContent.builder()
                .type("image_url")
                .imageUrl("https://example.com/second.png")
                .build(), "auto");

        assertThat(first).isNotEqualTo(second);
    }

    @Test
    void changesKeyWhenToolCallIdOrInputChanges() {
        String original = keyFor(toolUse("call-1", Map.of("city", "上海")), "auto");
        String differentCallId = keyFor(toolUse("call-2", Map.of("city", "上海")), "auto");
        String differentInput = keyFor(toolUse("call-1", Map.of("city", "北京")), "auto");

        assertThat(original).isNotEqualTo(differentCallId);
        assertThat(original).isNotEqualTo(differentInput);
    }

    @Test
    void changesKeyWhenToolChoiceChanges() {
        UnifiedContent content = UnifiedContent.builder().type("text").text("查询天气").build();

        assertThat(keyFor(content, "auto")).isNotEqualTo(keyFor(content, "required"));
    }

    private String keyFor(UnifiedContent content, String toolChoice) {
        UnifiedChatRequest request = UnifiedChatRequest.builder()
                .model("test-model")
                .messages(List.of(UnifiedMessage.builder()
                        .role("user")
                        .contents(List.of(content))
                        .build()))
                .toolChoice(toolChoice)
                .build();
        return builder.build(request, 1L);
    }

    private UnifiedContent toolUse(String callId, Object input) {
        return UnifiedContent.builder()
                .type("tool_use")
                .toolCallId(callId)
                .toolName("weather")
                .toolInput(input)
                .build();
    }
}
