package com.banlan.llmgateway.core.service;

import org.junit.jupiter.api.Test;
import org.springframework.http.codec.ServerSentEvent;

import java.lang.reflect.Method;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;

class ChatServiceDebugBufferTest {

    @Test
    void streamingDebugCaptureIsBoundedBeforeTheRequestCompletes() throws Exception {
        StringBuilder target = new StringBuilder();
        ServerSentEvent<String> event = ServerSentEvent.<String>builder()
                .data("x".repeat(1024 * 1024))
                .build();
        Method append = ChatService.class.getDeclaredMethod(
                "appendDebugSse", StringBuilder.class, ServerSentEvent.class);
        append.setAccessible(true);

        append.invoke(null, target, event);

        assertThat(target.length()).isLessThanOrEqualTo(512 * 1024);
    }

    @Test
    void streamingPathDoesNotIntroduceAnUnboundedBackpressureBuffer() throws Exception {
        String source = Files.readString(Path.of(
                "src/main/java/com/banlan/llmgateway/core/service/ChatService.java"));

        assertThat(source).doesNotContain(".onBackpressureBuffer()");
    }
}
