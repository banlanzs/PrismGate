package com.banlan.prismgate.core.service;

import com.banlan.prismgate.gateway.exception.GatewayException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpHeaders;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ChatRequestContextTest {

    private final ObjectMapper objectMapper = new ObjectMapper();

    @Test
    void parse_reusesModelStreamHeadersAndTraceId() {
        HttpHeaders headers = new HttpHeaders();
        headers.set("X-Request-Id", "request-123");
        String rawBody = "{\"model\":\"gateway-model\",\"stream\":true}";

        ChatRequestContext context = ChatRequestContext.parse(objectMapper, rawBody, headers);

        assertThat(context.rawBody()).isSameAs(rawBody);
        assertThat(context.gatewayModel()).isEqualTo("gateway-model");
        assertThat(context.streaming()).isTrue();
        assertThat(context.traceId()).isEqualTo("request-123");
        assertThat(context.clientHeaders()).isSameAs(headers);
        assertThat(context.body().path("model").asText()).isEqualTo("gateway-model");
    }

    @Test
    void parse_withPathModelBuildsGeminiBodyWithoutParsingAgain() throws Exception {
        String rawBody = "{\"contents\":[{\"role\":\"user\",\"parts\":[{\"text\":\"hi\"}]}]}";

        ChatRequestContext context = ChatRequestContext.parse(
                objectMapper, rawBody, HttpHeaders.EMPTY, "gemini-2.5-pro", true);

        assertThat(context.gatewayModel()).isEqualTo("gemini-2.5-pro");
        assertThat(context.streaming()).isTrue();
        assertThat(objectMapper.readTree(context.rawBody()).path("model").asText())
                .isEqualTo("gemini-2.5-pro");
        assertThat(context.body().path("contents").isArray()).isTrue();
    }

    @Test
    void parse_rejectsMalformedJson() {
        assertThatThrownBy(() -> ChatRequestContext.parse(
                objectMapper, "{not-json", HttpHeaders.EMPTY))
                .isInstanceOf(GatewayException.class)
                .extracting("code")
                .isEqualTo("invalid_json");
    }
}
