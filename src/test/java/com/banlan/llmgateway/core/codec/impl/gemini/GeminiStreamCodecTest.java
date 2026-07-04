package com.banlan.llmgateway.core.codec.impl.gemini;

import com.banlan.llmgateway.core.ir.UnifiedStreamChunk;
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

    private ServerSentEvent<String> sse(String data) {
        return ServerSentEvent.<String>builder().data(data).build();
    }
}
