package com.banlan.llmgateway.core.codec.impl.openai;

import com.banlan.llmgateway.core.ir.UnifiedStreamChunk;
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

    private ServerSentEvent<String> sse(String data) {
        return ServerSentEvent.<String>builder().data(data).build();
    }
}
