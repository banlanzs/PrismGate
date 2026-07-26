package com.banlan.prismgate.core.codec.impl.openai;

import com.banlan.prismgate.core.ir.UnifiedStreamChunk;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.springframework.http.codec.ServerSentEvent;
import reactor.core.publisher.Flux;
import reactor.test.StepVerifier;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class OpenAIStreamCodecTest {

    private final ObjectMapper objectMapper = new ObjectMapper();
    private final OpenAIChatCodec codec = new OpenAIChatCodec(objectMapper);

    @Test
    void decodeUpstreamStream_deltaAndFinish() {
        Flux<ServerSentEvent<String>> upstream = Flux.just(
                sse("{\"choices\":[{\"index\":0,\"delta\":{\"content\":\"hel\"},\"finish_reason\":null}]}"),
                sse("{\"choices\":[{\"index\":0,\"delta\":{\"content\":\"lo\"},\"finish_reason\":null}]}"),
                sse("{\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}"),
                sse("[DONE]"));

        StepVerifier.create(codec.decodeUpstreamStream(upstream))
                .assertNext(c -> assertThat(c.getDeltaText()).isEqualTo("hel"))
                .assertNext(c -> assertThat(c.getDeltaText()).isEqualTo("lo"))
                .assertNext(c -> {
                    assertThat(c.getDeltaText()).isNull();
                    assertThat(c.getFinishReason()).isEqualTo("stop");
                })
                .verifyComplete();
    }

    @Test
    void decodeUpstreamStream_mapsReasoningContentToReasoningNotText() {
        Flux<ServerSentEvent<String>> upstream = Flux.just(
                sse("{\"choices\":[{\"index\":0,\"delta\":{\"reasoning_content\":\"想一下\"},\"finish_reason\":null}]}"),
                // 别名字段：部分中转站用 reasoning
                sse("{\"choices\":[{\"index\":0,\"delta\":{\"reasoning\":\"再想想\"},\"finish_reason\":null}]}"),
                sse("{\"choices\":[{\"index\":0,\"delta\":{\"content\":\"答案\"},\"finish_reason\":null}]}"));

        StepVerifier.create(codec.decodeUpstreamStream(upstream))
                .assertNext(c -> {
                    assertThat(c.getDeltaReasoning()).isEqualTo("想一下");
                    assertThat(c.getDeltaText()).isNull();
                })
                .assertNext(c -> assertThat(c.getDeltaReasoning()).isEqualTo("再想想"))
                .assertNext(c -> {
                    assertThat(c.getDeltaText()).isEqualTo("答案");
                    assertThat(c.getDeltaReasoning()).isNull();
                })
                .verifyComplete();
    }

    @Test
    void encodeClientStream_writesReasoningContentField() throws Exception {
        List<ServerSentEvent<String>> events = codec.encodeClientStream(
                        Flux.just(UnifiedStreamChunk.builder().deltaReasoning("推理").build()))
                .collectList().block();

        assertThat(events).isNotNull();
        var delta = objectMapper.readTree(events.get(0).data()).path("choices").path(0).path("delta");
        assertThat(delta.path("reasoning_content").asText()).isEqualTo("推理");
        assertThat(delta.has("content")).isFalse();
    }

    @Test
    void decodeUpstreamStream_skipsEmptyChunk() {
        // role 声明 chunk (无 content/finish_reason) 跳过
        Flux<ServerSentEvent<String>> upstream = Flux.just(
                sse("{\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\"},\"finish_reason\":null}]}"),
                sse("{\"choices\":[{\"index\":0,\"delta\":{\"content\":\"hi\"},\"finish_reason\":null}]}"));
        StepVerifier.create(codec.decodeUpstreamStream(upstream))
                .assertNext(c -> assertThat(c.getDeltaText()).isEqualTo("hi"))
                .verifyComplete();
    }

    @Test
    void encodeClientStream_chunkAndDone() throws Exception {
        Flux<UnifiedStreamChunk> chunks = Flux.just(
                UnifiedStreamChunk.builder().deltaText("hel").build(),
                UnifiedStreamChunk.builder().deltaText("lo").build(),
                UnifiedStreamChunk.builder().finishReason("stop").build());

        List<String> datas = codec.encodeClientStream(chunks).map(ServerSentEvent::data).collectList().block();
        assertThat(datas).hasSize(4); // 3 chunks + [DONE]
        assertThat(datas.get(3)).isEqualTo("[DONE]");
        // 第一个 chunk: delta.content = hel
        Map<?, ?> first = objectMapper.readValue(datas.get(0), Map.class);
        assertThat(((List<?>) first.get("choices")).get(0) instanceof Map).isTrue();
        Map<?, ?> delta = (Map<?, ?>) ((Map<?, ?>) ((List<?>) first.get("choices")).get(0)).get("delta");
        assertThat(delta.get("content")).isEqualTo("hel");
        // 最后 chunk (非 DONE): finish_reason=stop
        Map<?, ?> last = objectMapper.readValue(datas.get(2), Map.class);
        Map<?, ?> choice = (Map<?, ?>) ((List<?>) last.get("choices")).get(0);
        assertThat(choice.get("finish_reason")).isEqualTo("stop");
        assertThat(first.get("object")).isEqualTo("chat.completion.chunk");
    }

    @Test
    void decodeUpstreamStream_accumulatesToolCalls() {
        Flux<ServerSentEvent<String>> upstream = Flux.just(
                sse("{\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"call_1\",\"type\":\"function\",\"function\":{\"name\":\"weather\",\"arguments\":\"\"}}]},\"finish_reason\":null}]}"),
                sse("{\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"index\":0,\"function\":{\"arguments\":\"{\\\"city\\\"\"}}]},\"finish_reason\":null}]}"),
                sse("{\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"index\":0,\"function\":{\"arguments\":\":\\\"BJ\\\"}\"}}]},\"finish_reason\":null}]}"),
                sse("{\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"tool_calls\"}]}"),
                sse("[DONE]"));

        StepVerifier.create(codec.decodeUpstreamStream(upstream))
                .assertNext(c -> {
                    assertThat(c.getToolUseDelta()).isNotNull();
                    assertThat(c.getToolUseDelta().getToolCallId()).isEqualTo("call_1");
                    assertThat(c.getToolUseDelta().getToolName()).isEqualTo("weather");
                    assertThat(((Map<?, ?>) c.getToolUseDelta().getToolInput()).get("city")).isEqualTo("BJ");
                })
                .assertNext(c -> assertThat(c.getFinishReason()).isEqualTo("tool_calls"))
                .verifyComplete();
    }

    @Test
    void encodeClientStream_toolUseEmitsToolCallsDelta() throws Exception {
        Flux<UnifiedStreamChunk> chunks = Flux.just(
                UnifiedStreamChunk.builder().toolUseDelta(
                        com.banlan.prismgate.core.ir.UnifiedContent.builder()
                                .type("tool_use").toolCallId("call_1").toolName("weather")
                                .toolInput(Map.of("city", "BJ")).build()).build(),
                UnifiedStreamChunk.builder().finishReason("tool_calls").build());

        List<String> datas = codec.encodeClientStream(chunks).map(ServerSentEvent::data).collectList().block();
        assertThat(datas.get(datas.size() - 1)).isEqualTo("[DONE]");
        Map<?, ?> first = objectMapper.readValue(datas.get(0), Map.class);
        Map<?, ?> delta = (Map<?, ?>) ((Map<?, ?>) ((List<?>) first.get("choices")).get(0)).get("delta");
        assertThat(delta.get("tool_calls")).isInstanceOf(List.class);
        Map<?, ?> tc = (Map<?, ?>) ((List<?>) delta.get("tool_calls")).get(0);
        assertThat(tc.get("id")).isEqualTo("call_1");
        Map<?, ?> fn = (Map<?, ?>) tc.get("function");
        assertThat(fn.get("name")).isEqualTo("weather");
        assertThat(fn.get("arguments").toString()).contains("BJ");
    }

    private ServerSentEvent<String> sse(String data) {
        return ServerSentEvent.<String>builder().data(data).build();
    }
}
