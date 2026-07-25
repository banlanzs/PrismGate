package com.banlan.prismgate.ingress.openai;

import com.banlan.prismgate.core.codec.impl.openai.OpenAIChatCodec;
import com.banlan.prismgate.core.service.ChatRequestContext;
import com.banlan.prismgate.core.service.ChatService;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.springframework.http.MediaType;
import org.springframework.http.codec.ServerSentEvent;
import org.springframework.test.web.reactive.server.WebTestClient;
import reactor.core.publisher.Flux;

import org.mockito.ArgumentCaptor;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class OpenAIChatControllerTest {

    @Test
    void streamRequest_usesStreamingResponseWithoutEventStreamAcceptHeader() throws Exception {
        ChatService chatService = mock(ChatService.class);
        ObjectMapper objectMapper = spy(new ObjectMapper());
        String rawBody = "{\"model\":\"mimo-v2.5-pro\",\"stream\":true}";
        when(chatService.chatStreamContext(eq(OpenAIChatCodec.PROTOCOL), any(ChatRequestContext.class),
                any(), any(), any()))
                .thenReturn(Flux.just(
                        ServerSentEvent.<String>builder().data("{\"choices\":[{\"delta\":{\"content\":\"OK\"}}]}").build(),
                        ServerSentEvent.<String>builder().data("[DONE]").build()));

        WebTestClient.bindToController(new OpenAIChatController(chatService, objectMapper))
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

        ArgumentCaptor<ChatRequestContext> requestCaptor = ArgumentCaptor.forClass(ChatRequestContext.class);
        verify(chatService).chatStreamContext(eq(OpenAIChatCodec.PROTOCOL), requestCaptor.capture(),
                any(), any(), any());
        assertThat(requestCaptor.getValue().gatewayModel()).isEqualTo("mimo-v2.5-pro");
        assertThat(requestCaptor.getValue().streaming()).isTrue();
        verify(objectMapper, times(1)).readTree(rawBody);
        verify(chatService, never()).chatNonStreamContext(eq(OpenAIChatCodec.PROTOCOL),
                any(ChatRequestContext.class), any(), any(), any());
    }
}
