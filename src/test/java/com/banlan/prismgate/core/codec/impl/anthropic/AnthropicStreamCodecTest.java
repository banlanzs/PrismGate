package com.banlan.prismgate.core.codec.impl.anthropic;

import com.banlan.prismgate.core.codec.StreamCodec;
import com.banlan.prismgate.core.ir.UnifiedContent;
import com.banlan.prismgate.core.ir.UnifiedStreamChunk;
import com.banlan.prismgate.core.ir.UnifiedUsage;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.springframework.http.codec.ServerSentEvent;
import reactor.core.publisher.Flux;
import reactor.test.StepVerifier;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatObject;

class AnthropicStreamCodecTest {

    private final ObjectMapper objectMapper = new ObjectMapper();
    private final AnthropicCodec codec = new AnthropicCodec(objectMapper);

    @Test
    void encodeClientStream_emitsAnthropicLifecycleAndToolUseEvents() throws Exception {
        StreamCodec streamCodec = (StreamCodec) codec;
        Flux<UnifiedStreamChunk> chunks = Flux.just(
                UnifiedStreamChunk.builder().deltaText("hello").build(),
                UnifiedStreamChunk.builder().toolUseDelta(UnifiedContent.builder()
                        .type("tool_use").toolCallId("toolu_1").toolName("weather")
                        .toolInput(Map.of("city", "BJ")).build()).build(),
                UnifiedStreamChunk.builder().finishReason("tool_calls")
                        .usage(UnifiedUsage.builder().completionTokens(12).build()).build());

        List<ServerSentEvent<String>> events = streamCodec.encodeClientStream(chunks).collectList().block();

        assertThat(events).isNotNull();
        assertThat(events).extracting(ServerSentEvent::event).containsExactly(
                "message_start",
                "content_block_start", "content_block_delta", "content_block_stop",
                "content_block_start", "content_block_delta", "content_block_stop",
                "message_delta", "message_stop");
        JsonNode toolStart = objectMapper.readTree(events.get(4).data());
        assertThat(toolStart.path("content_block").path("id").asText()).isEqualTo("toolu_1");
        JsonNode toolDelta = objectMapper.readTree(events.get(5).data());
        assertThat(toolDelta.path("delta").path("partial_json").asText()).isEqualTo("{\"city\":\"BJ\"}");
        JsonNode messageDelta = objectMapper.readTree(events.get(7).data());
        assertThat(messageDelta.path("delta").path("stop_reason").asText()).isEqualTo("tool_use");
        assertThat(messageDelta.path("usage").path("output_tokens").asInt()).isEqualTo(12);
    }

    @Test
    void decodeUpstreamStream_mapsTextToolUseAndUsage() {
        StreamCodec streamCodec = (StreamCodec) codec;
        Flux<ServerSentEvent<String>> upstream = Flux.just(
                sse("content_block_start", "{\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"\"}}"),
                sse("content_block_delta", "{\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"hello\"}}"),
                sse("content_block_start", "{\"type\":\"content_block_start\",\"index\":1,\"content_block\":{\"type\":\"tool_use\",\"id\":\"toolu_1\",\"name\":\"weather\",\"input\":{}}}"),
                sse("content_block_delta", "{\"type\":\"content_block_delta\",\"index\":1,\"delta\":{\"type\":\"input_json_delta\",\"partial_json\":\"{\\\"city\\\":\\\"BJ\\\"}\"}}"),
                sse("content_block_stop", "{\"type\":\"content_block_stop\",\"index\":1}"),
                sse("message_delta", "{\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"tool_use\"},\"usage\":{\"output_tokens\":12}}"));

        StepVerifier.create(streamCodec.decodeUpstreamStream(upstream))
                .assertNext(chunk -> assertThat(chunk.getDeltaText()).isEqualTo("hello"))
                .assertNext(chunk -> {
                    assertThat(chunk.getToolUseDelta().getToolCallId()).isEqualTo("toolu_1");
                    assertThat(chunk.getToolUseDelta().getToolName()).isEqualTo("weather");
                    assertThat(chunk.getToolUseDelta().getToolInput()).isEqualTo(Map.of("city", "BJ"));
                })
                .assertNext(chunk -> {
                    assertThat(chunk.getFinishReason()).isEqualTo("tool_calls");
                    assertThat(chunk.getUsage().getCompletionTokens()).isEqualTo(12);
                })
                .verifyComplete();
    }

    @Test
    void decodeUpstreamStream_mergesCacheUsageFromMessageStart() {
        Flux<ServerSentEvent<String>> upstream = Flux.just(
                sse("message_start", """
                        {"type":"message_start","message":{"usage":{"input_tokens":2,
                        "cache_read_input_tokens":253167,"cache_creation_input_tokens":5567}}}
                        """),
                sse("message_delta", """
                        {"type":"message_delta","delta":{"stop_reason":"end_turn"},
                        "usage":{"output_tokens":3568}}
                        """));

        StepVerifier.create(codec.decodeUpstreamStream(upstream))
                .assertNext(chunk -> {
                    UnifiedUsage usage = chunk.getUsage();
                    assertThat(usage.getPromptTokens()).isEqualTo(258736);
                    assertThat(usage.getCompletionTokens()).isEqualTo(3568);
                    assertThat(usage.getTotalTokens()).isEqualTo(262304);
                    assertThat(usage.getCacheReadTokens()).isEqualTo(253167);
                    assertThat(usage.getCacheWriteTokens()).isEqualTo(5567);
                })
                .verifyComplete();
    }

    @Test
    void decodeUpstreamStream_mapsThinkingDeltaToReasoningNotText() {
        // 扩展思考：thinking_delta 必须进 deltaReasoning，混进正文会污染回答
        Flux<ServerSentEvent<String>> upstream = Flux.just(
                sse("content_block_delta", """
                        {"type":"content_block_delta","index":0,"delta":{"type":"thinking_delta","thinking":"先拆解题目"}}
                        """),
                sse("content_block_delta", """
                        {"type":"content_block_delta","index":1,"delta":{"type":"text_delta","text":"答案是 42"}}
                        """));

        StepVerifier.create(codec.decodeUpstreamStream(upstream))
                .assertNext(chunk -> {
                    assertThat(chunk.getDeltaReasoning()).isEqualTo("先拆解题目");
                    assertThat(chunk.getDeltaText()).isNull();
                })
                .assertNext(chunk -> {
                    assertThat(chunk.getDeltaText()).isEqualTo("答案是 42");
                    assertThat(chunk.getDeltaReasoning()).isNull();
                })
                .verifyComplete();
    }

    @Test
    void encodeClientStream_emitsThinkingBlockBeforeText() throws Exception {
        Flux<UnifiedStreamChunk> chunks = Flux.just(
                UnifiedStreamChunk.builder().deltaReasoning("推理中").build(),
                UnifiedStreamChunk.builder().deltaText("结论").build(),
                UnifiedStreamChunk.builder().finishReason("stop").build());

        List<ServerSentEvent<String>> events = codec.encodeClientStream(chunks).collectList().block();

        assertThat(events).isNotNull();
        // thinking 块先开先关，再开 text 块
        assertThat(events).extracting(ServerSentEvent::event).containsExactly(
                "message_start",
                "content_block_start", "content_block_delta",
                "content_block_stop",
                "content_block_start", "content_block_delta",
                "content_block_stop",
                "message_delta", "message_stop");
        JsonNode thinkingStart = objectMapper.readTree(events.get(1).data());
        assertThat(thinkingStart.path("content_block").path("type").asText()).isEqualTo("thinking");
        JsonNode thinkingDelta = objectMapper.readTree(events.get(2).data());
        assertThat(thinkingDelta.path("delta").path("type").asText()).isEqualTo("thinking_delta");
        assertThat(thinkingDelta.path("delta").path("thinking").asText()).isEqualTo("推理中");
        JsonNode textDelta = objectMapper.readTree(events.get(5).data());
        assertThat(textDelta.path("delta").path("text").asText()).isEqualTo("结论");
    }

    @Test
    void decodeUpstreamStream_readsInputTokensFromMessageDeltaWhenStartUsageEmpty() {
        // LongCat 等中转站：message_start.usage={}，input/output 都在 message_delta.usage
        Flux<ServerSentEvent<String>> upstream = Flux.just(
                sse("message_start", """
                        {"type":"message_start","message":{"id":"m1","role":"assistant","content":[],
                        "usage":{}}}
                        """),
                sse("content_block_delta", """
                        {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"hi"}}
                        """),
                sse("message_delta", """
                        {"type":"message_delta","delta":{"stop_reason":"end_turn"},
                        "usage":{"input_tokens":128,"output_tokens":42}}
                        """));

        StepVerifier.create(codec.decodeUpstreamStream(upstream))
                .assertNext(chunk -> assertThat(chunk.getDeltaText()).isEqualTo("hi"))
                .assertNext(chunk -> {
                    UnifiedUsage usage = chunk.getUsage();
                    assertThat(usage.getPromptTokens()).isEqualTo(128);
                    assertThat(usage.getCompletionTokens()).isEqualTo(42);
                    assertThat(usage.getTotalTokens()).isEqualTo(170);
                })
                .verifyComplete();
    }

    private ServerSentEvent<String> sse(String event, String data) {
        return ServerSentEvent.<String>builder().event(event).data(data).build();
    }
}
