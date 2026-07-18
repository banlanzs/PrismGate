package com.banlan.llmgateway.admin.controller;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.springframework.http.MediaType;
import org.springframework.http.codec.ServerSentEvent;
import org.springframework.test.web.reactive.server.WebTestClient;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class PlaygroundControllerTest {

    @Test
    void chat_buildsOpenAiRequestWithConversationSettings() throws Exception {
        ObjectMapper objectMapper = new ObjectMapper();
        PlaygroundController.PlaygroundGateway gateway = mock(PlaygroundController.PlaygroundGateway.class);
        when(gateway.chatStream(any(), eq(null), any(), any(), any()))
                .thenReturn(Flux.just(ServerSentEvent.builder("{\"choices\":[{\"delta\":{\"content\":\"hello\"}}]}").build()));

        String request = """
                {
                  "model":"gateway-model",
                  "temperature":0.7,
                  "maxTokens":512,
                  "systemPrompt":"Be concise.",
                  "messages":[
                    {"role":"user","content":"Hi"},
                    {"role":"assistant","content":"Hello"},
                    {"role":"user","content":"Again"}
                  ]
                }
                """;

        WebTestClient.bindToController(new PlaygroundController(gateway, objectMapper)).build()
                .post().uri("/api/playground/chat")
                .contentType(MediaType.APPLICATION_JSON)
                .accept(MediaType.TEXT_EVENT_STREAM)
                .bodyValue(request)
                .exchange()
                .expectStatus().isOk()
                .expectHeader().contentTypeCompatibleWith(MediaType.TEXT_EVENT_STREAM);

        var captor = org.mockito.ArgumentCaptor.forClass(String.class);
        verify(gateway).chatStream(captor.capture(), eq(null), any(), any(), any());
        JsonNode body = objectMapper.readTree(captor.getValue());
        assertThat(body.path("stream").asBoolean()).isTrue();
        assertThat(body.path("temperature").asDouble()).isEqualTo(0.7);
        assertThat(body.path("max_tokens").asInt()).isEqualTo(512);
        assertThat(body.path("messages")).hasSize(4);
        assertThat(body.path("messages").get(0).path("role").asText()).isEqualTo("system");
    }

    @Test
    void chat_withChannelId_usesFixedChannelStreamPath() {
        PlaygroundController.PlaygroundGateway gateway = mock(PlaygroundController.PlaygroundGateway.class);
        when(gateway.chatStream(any(), eq(7L), any(), any(), any()))
                .thenReturn(Flux.just(ServerSentEvent.builder("[DONE]").build()));

        WebTestClient.bindToController(new PlaygroundController(gateway, new ObjectMapper())).build()
                .post().uri("/api/playground/chat")
                .contentType(MediaType.APPLICATION_JSON)
                .accept(MediaType.TEXT_EVENT_STREAM)
                .bodyValue("{\"model\":\"gateway-model\",\"channelId\":7,\"messages\":[{\"role\":\"user\",\"content\":\"Hi\"}]}")
                .exchange()
                .expectStatus().isOk()
                .expectHeader().contentTypeCompatibleWith(MediaType.TEXT_EVENT_STREAM);

        verify(gateway).chatStream(any(), eq(7L), any(), any(), any());
    }

    @Test
    void chat_streamFalse_usesNonStreamPath() {
        PlaygroundController.PlaygroundGateway gateway = mock(PlaygroundController.PlaygroundGateway.class);
        when(gateway.chat(any(), eq(null), any(), any(), any()))
                .thenReturn(Mono.just("{\"choices\":[{\"message\":{\"content\":\"hello\"}}]}"));

        WebTestClient.bindToController(new PlaygroundController(gateway, new ObjectMapper())).build()
                .post().uri("/api/playground/chat")
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue("{\"model\":\"gateway-model\",\"stream\":false,\"messages\":[{\"role\":\"user\",\"content\":\"Hi\"}]}")
                .exchange()
                .expectStatus().isOk()
                .expectHeader().contentTypeCompatibleWith(MediaType.APPLICATION_JSON)
                .expectBody(String.class).isEqualTo("{\"choices\":[{\"message\":{\"content\":\"hello\"}}]}");

        verify(gateway).chat(any(), eq(null), any(), any(), any());
    }
}
