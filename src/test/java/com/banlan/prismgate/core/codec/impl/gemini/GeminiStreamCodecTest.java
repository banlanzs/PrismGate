package com.banlan.prismgate.core.codec.impl.gemini;

import com.banlan.prismgate.core.ir.UnifiedStreamChunk;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.springframework.http.codec.ServerSentEvent;
import reactor.core.publisher.Flux;
import reactor.test.StepVerifier;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class GeminiStreamCodecTest {

    private final ObjectMapper objectMapper = new ObjectMapper();
    private final GeminiCodec codec = new GeminiCodec(objectMapper);

    @Test
    void decodeUpstreamStream_deltaAndFinish() {
        Flux<ServerSentEvent<String>> upstream = Flux.just(
                sse("{\"candidates\":[{\"index\":0,\"content\":{\"role\":\"model\",\"parts\":[{\"text\":\"hel\"}]}}]}"),
                sse("{\"candidates\":[{\"index\":0,\"content\":{\"role\":\"model\",\"parts\":[{\"text\":\"lo\"}]}}]}"),
                sse("{\"candidates\":[{\"index\":0,\"content\":{\"role\":\"model\",\"parts\":[]},\"finishReason\":\"STOP\"}]}"));

        StepVerifier.create(codec.decodeUpstreamStream(upstream))
                .assertNext(c -> assertThat(c.getDeltaText()).isEqualTo("hel"))
                .assertNext(c -> assertThat(c.getDeltaText()).isEqualTo("lo"))
                .assertNext(c -> {
                    assertThat(c.getDeltaText()).isNull();
                    assertThat(c.getFinishReason()).isEqualTo("stop"); // STOP -> stop
                })
                .verifyComplete();
    }

    @Test
    void decodeUpstreamStream_keepsThoughtPartsOutOfText() {
        // 思考模型：thought=true 的 part 是推理，混进正文会把思考过程当答案返回
        Flux<ServerSentEvent<String>> upstream = Flux.just(
                sse("{\"candidates\":[{\"index\":0,\"content\":{\"role\":\"model\",\"parts\":["
                        + "{\"text\":\"先算一下\",\"thought\":true},{\"text\":\"答案是 42\"}]}}]}"));

        StepVerifier.create(codec.decodeUpstreamStream(upstream))
                .assertNext(c -> {
                    assertThat(c.getDeltaReasoning()).isEqualTo("先算一下");
                    assertThat(c.getDeltaText()).isNull();
                })
                .assertNext(c -> {
                    assertThat(c.getDeltaText()).isEqualTo("答案是 42");
                    assertThat(c.getDeltaReasoning()).isNull();
                })
                .verifyComplete();
    }

    @Test
    void encodeClientStream_marksReasoningPartAsThought() throws Exception {
        List<ServerSentEvent<String>> events = codec.encodeClientStream(
                        Flux.just(UnifiedStreamChunk.builder().deltaReasoning("推理").build()))
                .collectList().block();

        assertThat(events).isNotNull();
        var part = objectMapper.readTree(events.get(0).data())
                .path("candidates").path(0).path("content").path("parts").path(0);
        assertThat(part.path("text").asText()).isEqualTo("推理");
        assertThat(part.path("thought").asBoolean()).isTrue();
    }

    @Test
    void encodeClientStream_chunks() throws Exception {
        Flux<UnifiedStreamChunk> chunks = Flux.just(
                UnifiedStreamChunk.builder().deltaText("hel").build(),
                UnifiedStreamChunk.builder().finishReason("stop").build());

        List<String> datas = codec.encodeClientStream(chunks).map(ServerSentEvent::data).collectList().block();
        assertThat(datas).hasSize(2); // Gemini 无 [DONE]
        // 第一个: parts[0].text = hel, role=model
        Map<?, ?> first = objectMapper.readValue(datas.get(0), Map.class);
        Map<?, ?> candidate = (Map<?, ?>) ((List<?>) first.get("candidates")).get(0);
        Map<?, ?> content = (Map<?, ?>) candidate.get("content");
        assertThat(content.get("role")).isEqualTo("model");
        assertThat(((List<?>) content.get("parts")).get(0) instanceof Map).isTrue();
        Map<?, ?> part = (Map<?, ?>) ((List<?>) content.get("parts")).get(0);
        assertThat(part.get("text")).isEqualTo("hel");
        // 最后: finishReason STOP
        Map<?, ?> last = objectMapper.readValue(datas.get(1), Map.class);
        Map<?, ?> lastCand = (Map<?, ?>) ((List<?>) last.get("candidates")).get(0);
        assertThat(lastCand.get("finishReason")).isEqualTo("STOP");
    }

    @Test
    void decodeUpstreamStream_functionCall_emitsToolUseAndToolCallsFinish() {
        Flux<ServerSentEvent<String>> upstream = Flux.just(
                sse("{\"candidates\":[{\"content\":{\"role\":\"model\",\"parts\":["
                        + "{\"functionCall\":{\"name\":\"weather\",\"args\":{\"city\":\"BJ\"}}}]},"
                        + "\"finishReason\":\"STOP\"}]}"));

        StepVerifier.create(codec.decodeUpstreamStream(upstream))
                .assertNext(c -> {
                    assertThat(c.getToolUseDelta()).isNotNull();
                    assertThat(c.getToolUseDelta().getType()).isEqualTo("tool_use");
                    assertThat(c.getToolUseDelta().getToolName()).isEqualTo("weather");
                    assertThat(((Map<?, ?>) c.getToolUseDelta().getToolInput()).get("city")).isEqualTo("BJ");
                })
                .assertNext(c -> assertThat(c.getFinishReason()).isEqualTo("tool_calls"))
                .verifyComplete();
    }

    @Test
    void encodeClientStream_toolUseDelta_emitsFunctionCallPart() throws Exception {
        Flux<UnifiedStreamChunk> chunks = Flux.just(
                UnifiedStreamChunk.builder()
                        .toolUseDelta(com.banlan.prismgate.core.ir.UnifiedContent.builder()
                                .type("tool_use").toolName("weather").toolCallId("weather")
                                .toolInput(Map.of("city", "BJ")).build())
                        .build(),
                UnifiedStreamChunk.builder().finishReason("tool_calls").build());

        List<String> datas = codec.encodeClientStream(chunks).map(ServerSentEvent::data).collectList().block();
        assertThat(datas).hasSize(2);
        Map<?, ?> first = objectMapper.readValue(datas.get(0), Map.class);
        Map<?, ?> cand = (Map<?, ?>) ((List<?>) first.get("candidates")).get(0);
        Map<?, ?> content = (Map<?, ?>) cand.get("content");
        Map<?, ?> part = (Map<?, ?>) ((List<?>) content.get("parts")).get(0);
        Map<?, ?> fc = (Map<?, ?>) part.get("functionCall");
        assertThat(fc.get("name")).isEqualTo("weather");
        assertThat(((Map<?, ?>) fc.get("args")).get("city")).isEqualTo("BJ");
        Map<?, ?> last = objectMapper.readValue(datas.get(1), Map.class);
        Map<?, ?> lastCand = (Map<?, ?>) ((List<?>) last.get("candidates")).get(0);
        assertThat(lastCand.get("finishReason")).isEqualTo("STOP");
    }

    private ServerSentEvent<String> sse(String data) {
        return ServerSentEvent.<String>builder().data(data).build();
    }
}
