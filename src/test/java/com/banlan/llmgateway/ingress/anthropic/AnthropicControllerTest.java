package com.banlan.llmgateway.ingress.anthropic;

import com.banlan.llmgateway.core.codec.impl.anthropic.AnthropicCodec;
import com.banlan.llmgateway.core.service.ChatService;
import com.banlan.llmgateway.infra.config.WebFluxConfig;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.springframework.http.MediaType;
import org.springframework.http.codec.ServerSentEvent;
import org.springframework.test.web.reactive.server.WebTestClient;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class AnthropicControllerTest {

    @Test
    void largeClaudeCodeRequest_overDefault256KiBLimit_isAccepted() {
        ChatService chatService = mock(ChatService.class);
        String rawBody = "{\"model\":\"claude-test\",\"stream\":true,\"messages\":[{\"role\":\"user\",\"content\":\""
                + "x".repeat(300 * 1024) + "\"}]}";
        when(chatService.chatStream(eq(AnthropicCodec.PROTOCOL), anyString(), any(), any(), any(), any()))
                .thenReturn(Flux.just(ServerSentEvent.<String>builder()
                        .event("message_stop").data("{\"type\":\"message_stop\"}").build()));

        WebTestClient.bindToController(new AnthropicController(chatService, new ObjectMapper()))
                .httpMessageCodecs(new WebFluxConfig()::configureHttpMessageCodecs)
                .build()
                .post()
                .uri("/v1/messages")
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(rawBody)
                .exchange()
                .expectStatus().isOk()
                .expectHeader().contentTypeCompatibleWith(MediaType.TEXT_EVENT_STREAM);
    }
    @Test
    void streamRequest_usesStreamingResponseWithoutEventStreamAcceptHeader() {
        ChatService chatService = mock(ChatService.class);
        String rawBody = "{\"model\":\"claude-test\",\"stream\":true}";
        when(chatService.chatStream(eq(AnthropicCodec.PROTOCOL), eq(rawBody), any(), any(), any(), any()))
                .thenReturn(Flux.just(
                        ServerSentEvent.<String>builder().event("message_start").data("{\"type\":\"message_start\"}").build(),
                        ServerSentEvent.<String>builder().event("message_stop").data("{\"type\":\"message_stop\"}").build()));
        when(chatService.chatNonStream(eq(AnthropicCodec.PROTOCOL), eq(rawBody), any(), any(), any(), any()))
                .thenReturn(Mono.just("{\"type\":\"message\"}"));

        WebTestClient.bindToController(new AnthropicController(chatService, new ObjectMapper()))
                .build()
                .post()
                .uri("/v1/messages")
                .accept(MediaType.APPLICATION_JSON)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(rawBody)
                .exchange()
                .expectStatus().isOk()
                .expectHeader().contentTypeCompatibleWith(MediaType.TEXT_EVENT_STREAM)
                .expectBody(String.class)
                .value(body -> org.assertj.core.api.Assertions.assertThat(body)
                        .contains("event:message_start", "event:message_stop"));

        verify(chatService).chatStream(eq(AnthropicCodec.PROTOCOL), eq(rawBody), any(), any(), any(), any());
        verify(chatService, never()).chatNonStream(eq(AnthropicCodec.PROTOCOL), eq(rawBody), any(), any(), any(), any());
    }
}
