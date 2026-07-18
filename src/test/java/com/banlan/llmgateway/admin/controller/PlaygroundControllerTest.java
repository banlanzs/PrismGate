package com.banlan.llmgateway.admin.controller;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.springframework.http.MediaType;
import org.springframework.test.web.reactive.server.WebTestClient;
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
        when(gateway.chat(any(), eq(null), any(), any(), any()))
                .thenReturn(Mono.just("{\"choices\":[{\"message\":{\"content\":\"hello\"}}]}"));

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
                .bodyValue(request)
                .exchange()
                .expectStatus().isOk()
                .expectBody(String.class).isEqualTo("{\"choices\":[{\"message\":{\"content\":\"hello\"}}]}");

        var captor = org.mockito.ArgumentCaptor.forClass(String.class);
        verify(gateway).chat(captor.capture(), eq(null), any(), any(), any());
        JsonNode body = objectMapper.readTree(captor.getValue());
        assertThat(body.path("stream").asBoolean()).isFalse();
        assertThat(body.path("temperature").asDouble()).isEqualTo(0.7);
        assertThat(body.path("max_tokens").asInt()).isEqualTo(512);
        assertThat(body.path("messages")).hasSize(4);
        assertThat(body.path("messages").get(0).path("role").asText()).isEqualTo("system");
    }

    @Test
    void chat_withChannelId_usesFixedChannelPath() {
        PlaygroundController.PlaygroundGateway gateway = mock(PlaygroundController.PlaygroundGateway.class);
        when(gateway.chat(any(), eq(7L), any(), any(), any()))
                .thenReturn(Mono.just("{}"));

        WebTestClient.bindToController(new PlaygroundController(gateway, new ObjectMapper())).build()
                .post().uri("/api/playground/chat")
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue("{\"model\":\"gateway-model\",\"channelId\":7,\"messages\":[{\"role\":\"user\",\"content\":\"Hi\"}]}")
                .exchange()
                .expectStatus().isOk();

        verify(gateway).chat(any(), eq(7L), any(), any(), any());
    }
}
