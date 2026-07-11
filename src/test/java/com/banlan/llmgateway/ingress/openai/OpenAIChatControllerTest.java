package com.banlan.llmgateway.ingress.openai;

import com.banlan.llmgateway.core.codec.impl.openai.OpenAIChatCodec;
import com.banlan.llmgateway.core.service.ChatService;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.springframework.http.MediaType;
import org.springframework.http.codec.ServerSentEvent;
import org.springframework.test.web.reactive.server.WebTestClient;
import reactor.core.publisher.Flux;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class OpenAIChatControllerTest {

    @Test
    void streamRequest_usesStreamingResponseWithoutEventStreamAcceptHeader() {
        ChatService chatService = mock(ChatService.class);
        String rawBody = "{\"model\":\"mimo-v2.5-pro\",\"stream\":true}";
        when(chatService.chatStream(eq(OpenAIChatCodec.PROTOCOL), eq(rawBody), any(), any(), any(), any()))
                .thenReturn(Flux.just(
                        ServerSentEvent.<String>builder().data("{\"choices\":[{\"delta\":{\"content\":\"OK\"}}]}").build(),
                        ServerSentEvent.<String>builder().data("[DONE]").build()));

        WebTestClient.bindToController(new OpenAIChatController(chatService, new ObjectMapper()))
                .build()
                .post()
                .uri("/v1/chat/completions")
                .accept(MediaType.APPLICATION_JSON)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(rawBody)
                .exchange()
                .expectStatus().isOk()
                .expectHeader().contentTypeCompatibleWith(MediaType.TEXT_EVENT_STREAM)
                .expectBody(String.class)
                .value(body -> org.assertj.core.api.Assertions.assertThat(body).contains("OK", "[DONE]"));

        verify(chatService).chatStream(eq(OpenAIChatCodec.PROTOCOL), eq(rawBody), any(), any(), any(), any());
        verify(chatService, never()).chatNonStream(eq(OpenAIChatCodec.PROTOCOL), eq(rawBody), any(), any(), any(), any());
    }
}
