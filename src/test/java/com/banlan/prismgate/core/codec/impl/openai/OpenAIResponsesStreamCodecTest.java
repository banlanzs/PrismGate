package com.banlan.prismgate.core.codec.impl.openai;

import com.banlan.prismgate.core.ir.UnifiedContent;
import com.banlan.prismgate.core.ir.UnifiedStreamChunk;
import com.banlan.prismgate.core.ir.UnifiedUsage;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.springframework.http.codec.ServerSentEvent;
import reactor.core.publisher.Flux;
import reactor.test.StepVerifier;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * OpenAIResponsesCodec 流式测试 (W10.2).
 * 验证 decodeUpstreamStream(上游 Responses 事件 -> IR chunks) 与
 * encodeClientStream(IR chunks -> Responses 事件序列).
 */
class OpenAIResponsesStreamCodecTest {

    private final ObjectMapper objectMapper = new ObjectMapper();
    private final OpenAIResponsesCodec codec = new OpenAIResponsesCodec(objectMapper);

    private ServerSentEvent<String> sse(String event, String dataJson) {
        return ServerSentEvent.<String>builder().event(event).data(dataJson).build();
    }

    // ===== decodeUpstreamStream =====

    @Test
    void decodeUpstreamStream_textDeltaAndCompleted() {
        // 上游 Responses 事件: created -> output_text.delta(x2) -> completed
        Flux<ServerSentEvent<String>> upstream = Flux.just(
                sse("response.created", "{\"type\":\"response.created\",\"response\":{\"id\":\"r1\",\"status\":\"in_progress\"}}"),
                sse("response.output_text.delta", "{\"type\":\"response.output_text.delta\",\"delta\":\"hel\"}"),
                sse("response.output_text.delta", "{\"type\":\"response.output_text.delta\",\"delta\":\"lo\"}"),
                sse("response.completed", "{\"type\":\"response.completed\",\"response\":{\"id\":\"r1\",\"status\":\"completed\",\"usage\":{\"input_tokens\":5,\"output_tokens\":10,\"total_tokens\":15}}}"));

        StepVerifier.create(codec.decodeUpstreamStream(upstream))
                .assertNext(c -> {
                    assertThat(c.getDeltaText()).isEqualTo("hel");
                    assertThat(c.getFinishReason()).isNull();
                })
                .assertNext(c -> assertThat(c.getDeltaText()).isEqualTo("lo"))
                .assertNext(c -> {
                    assertThat(c.getDeltaText()).isNull();
                    assertThat(c.getFinishReason()).isEqualTo("stop"); // completed -> stop
                    assertThat(c.getUsage().getPromptTokens()).isEqualTo(5);
                    assertThat(c.getUsage().getCompletionTokens()).isEqualTo(10);
                    assertThat(c.getUsage().getTotalTokens()).isEqualTo(15);
                })
                .verifyComplete();
    }

    @Test
    void decodeUpstreamStream_functionCallArgumentsAccumulated() {
        // 工具调用: output_item.added(function_call) -> arguments.delta(x2) -> arguments.done -> completed
        Flux<ServerSentEvent<String>> upstream = Flux.just(
                sse("response.output_item.added", "{\"type\":\"response.output_item.added\",\"item\":{\"type\":\"function_call\",\"call_id\":\"call_1\",\"name\":\"weather\"}}"),
                sse("response.function_call_arguments.delta", "{\"type\":\"response.function_call_arguments.delta\",\"delta\":\"{\\\"cit\"}"),
                sse("response.function_call_arguments.delta", "{\"type\":\"response.function_call_arguments.delta\",\"delta\":\"y\\\":\\\"BJ\\\"}\"}"),
                sse("response.function_call_arguments.done", "{\"type\":\"response.function_call_arguments.done\",\"arguments\":\"{\\\"city\\\":\\\"BJ\\\"}\"}"),
                sse("response.completed", "{\"type\":\"response.completed\",\"response\":{\"status\":\"completed\",\"usage\":{\"input_tokens\":1,\"output_tokens\":2,\"total_tokens\":3}}}"));

        StepVerifier.create(codec.decodeUpstreamStream(upstream))
                .assertNext(c -> {
                    // arguments.done 发 tool_use (累积的 arguments 二次解析)
                    assertThat(c.getToolUseDelta()).isNotNull();
                    assertThat(c.getToolUseDelta().getType()).isEqualTo("tool_use");
                    assertThat(c.getToolUseDelta().getToolCallId()).isEqualTo("call_1");
                    assertThat(c.getToolUseDelta().getToolName()).isEqualTo("weather");
                    assertThat(((Map<?, ?>) c.getToolUseDelta().getToolInput()).get("city")).isEqualTo("BJ");
                })
                .assertNext(c -> {
                    // 见过 function_call 时 completed 应映射为 tool_calls（供 Chat 客户端继续工具循环）
                    assertThat(c.getFinishReason()).isEqualTo("tool_calls");
                    assertThat(c.getUsage().getTotalTokens()).isEqualTo(3);
                })
                .verifyComplete();
    }

    @Test
    void decodeUpstreamStream_skipsReasoningAndUnknownEvents() {
        // reasoning_text.delta 等未知事件跳过, 只取 output_text.delta
        Flux<ServerSentEvent<String>> upstream = Flux.just(
                sse("response.reasoning_text.delta", "{\"type\":\"response.reasoning_text.delta\",\"delta\":\"thinking...\"}"),
                sse("response.output_text.delta", "{\"type\":\"response.output_text.delta\",\"delta\":\"answer\"}"));
        StepVerifier.create(codec.decodeUpstreamStream(upstream))
                .assertNext(c -> assertThat(c.getDeltaText()).isEqualTo("answer"))
                .verifyComplete();
    }

    // ===== encodeClientStream =====

    @Test
    void encodeClientStream_textOnlyEmitsLifecycleEvents() throws Exception {
        // IR chunks: 2 个文本 delta -> finishReason + usage
        Flux<UnifiedStreamChunk> chunks = Flux.just(
                UnifiedStreamChunk.builder().deltaText("hel").build(),
                UnifiedStreamChunk.builder().deltaText("lo").build(),
                UnifiedStreamChunk.builder().finishReason("stop")
                        .usage(UnifiedUsage.builder().promptTokens(5).completionTokens(10).totalTokens(15).build())
                        .build());

        List<ServerSentEvent<String>> events = codec.encodeClientStream(chunks).collectList().block();
        List<String> types = new ArrayList<>();
        for (ServerSentEvent<String> e : events) {
            JsonNode n = objectMapper.readTree(e.data());
            types.add(n.get("type").asText());
        }

        // 期望事件序列
        assertThat(types).containsExactly(
                "response.created",
                "response.output_item.added",
                "response.content_part.added",
                "response.output_text.delta",
                "response.output_text.delta",
                "response.output_text.done",
                "response.content_part.done",
                "response.output_item.done",
                "response.completed");
        // 首个 delta 内容
        JsonNode firstDelta = objectMapper.readTree(events.get(3).data());
        assertThat(firstDelta.get("delta").asText()).isEqualTo("hel");
        // output_text.done 含完整文本
        JsonNode textDone = objectMapper.readTree(events.get(5).data());
        assertThat(textDone.get("text").asText()).isEqualTo("hello");
        // completed 事件 status
        JsonNode completed = objectMapper.readTree(events.get(8).data());
        assertThat(completed.get("response").get("status").asText()).isEqualTo("completed");
    }

    @Test
    void encodeClientStream_toolUseEmitsFunctionCallEvents() throws Exception {
        // IR chunks: 文本 delta + tool_use -> finishReason
        Flux<UnifiedStreamChunk> chunks = Flux.just(
                UnifiedStreamChunk.builder().deltaText("let me check").build(),
                UnifiedStreamChunk.builder().toolUseDelta(UnifiedContent.builder().type("tool_use")
                        .toolCallId("call_1").toolName("weather")
                        .toolInput(java.util.Map.of("city", "BJ")).build()).build(),
                UnifiedStreamChunk.builder().finishReason("tool_calls").build());

        List<ServerSentEvent<String>> events = codec.encodeClientStream(chunks).collectList().block();
        List<String> types = new ArrayList<>();
        for (ServerSentEvent<String> e : events) {
            types.add(objectMapper.readTree(e.data()).get("type").asText());
        }

        // 文本事件 + 关闭 message item + function_call 事件 + completed
        assertThat(types).contains(
                "response.output_text.delta",
                "response.output_text.done",
                "response.output_item.done",
                "response.output_item.added",          // function_call item added
                "response.function_call_arguments.done",
                "response.output_item.done",          // function_call item done
                "response.completed");
        // function_call arguments 是 JSON 字符串
        JsonNode fcArgsDone = objectMapper.readTree(
                events.stream().filter(e -> {
                    try { return "response.function_call_arguments.done".equals(objectMapper.readTree(e.data()).get("type").asText()); }
                    catch (Exception ex) { return false; }
                }).findFirst().orElseThrow().data());
        assertThat(fcArgsDone.get("arguments").isTextual()).isTrue();
        JsonNode args = objectMapper.readTree(fcArgsDone.get("arguments").asText());
        assertThat(args.get("city").asText()).isEqualTo("BJ");
    }

    @Test
    void encodeClientStream_noChunksStillEmitsCreatedAndCompleted() throws Exception {
        // 空 chunks 流也应发 created + completed (防御性)
        List<ServerSentEvent<String>> events = codec.encodeClientStream(Flux.empty()).collectList().block();
        List<String> types = new ArrayList<>();
        for (ServerSentEvent<String> e : events) {
            types.add(objectMapper.readTree(e.data()).get("type").asText());
        }
        // 懒启动：空流仍发 created + completed；无文本不发 output_item/message 生命周期
        assertThat(types).containsExactly("response.created", "response.completed");
        assertThat(types).doesNotContain("response.output_text.delta");
    }

    @Test
    void decodeUpstreamStream_completedWithFunctionCallMarksToolCalls() {
        Flux<ServerSentEvent<String>> upstream = Flux.just(
                sse("response.output_item.added",
                        "{\"type\":\"response.output_item.added\",\"item\":{\"type\":\"function_call\",\"call_id\":\"call_1\",\"name\":\"read_file\",\"arguments\":\"\"}}"),
                sse("response.function_call_arguments.delta",
                        "{\"type\":\"response.function_call_arguments.delta\",\"call_id\":\"call_1\",\"delta\":\"{\\\"path\\\":\\\"a.java\\\"}\"}"),
                sse("response.function_call_arguments.done",
                        "{\"type\":\"response.function_call_arguments.done\",\"call_id\":\"call_1\",\"arguments\":\"{\\\"path\\\":\\\"a.java\\\"}\"}"),
                sse("response.completed",
                        "{\"type\":\"response.completed\",\"response\":{\"status\":\"completed\",\"output\":[{\"type\":\"function_call\",\"call_id\":\"call_1\",\"name\":\"read_file\"}],\"usage\":{\"input_tokens\":10,\"output_tokens\":5,\"total_tokens\":15}}}"));

        StepVerifier.create(codec.decodeUpstreamStream(upstream))
                .assertNext(c -> {
                    assertThat(c.getToolUseDelta()).isNotNull();
                    assertThat(c.getToolUseDelta().getToolName()).isEqualTo("read_file");
                })
                .assertNext(c -> {
                    assertThat(c.getFinishReason()).isEqualTo("tool_calls");
                    assertThat(c.getUsage().getTotalTokens()).isEqualTo(15);
                })
                .verifyComplete();
    }
}
