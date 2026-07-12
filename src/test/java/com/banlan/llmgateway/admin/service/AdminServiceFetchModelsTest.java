package com.banlan.llmgateway.admin.service;

import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;
import org.springframework.web.reactive.function.client.ClientRequest;
import org.springframework.web.reactive.function.client.ClientResponse;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Mono;

import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class AdminServiceFetchModelsTest {

    @Test
    void fetchUpstreamModels_usesAnthropicHeaders() {
        AtomicReference<ClientRequest> requestRef = new AtomicReference<>();
        AdminService service = serviceRespondingWith(requestRef,
                "{\"data\":[{\"id\":\"claude-sonnet-4-20250514\"}]}");

        List<String> models = service.fetchUpstreamModels(
                "https://api.anthropic.com", "test-key", "ANTHROPIC").block();

        ClientRequest request = requestRef.get();
        assertThat(request.url().toString()).isEqualTo("https://api.anthropic.com/v1/models");
        assertThat(request.headers().getFirst("x-api-key")).isEqualTo("test-key");
        assertThat(request.headers().getFirst("Authorization")).isEqualTo("Bearer test-key");
        assertThat(request.headers().getFirst("anthropic-version")).isEqualTo("2023-06-01");
        assertThat(models).containsExactly("claude-sonnet-4-20250514");
    }

    @Test
    void fetchUpstreamModels_parsesGeminiModelsAndUsesEncodedKeyQuery() {
        AtomicReference<ClientRequest> requestRef = new AtomicReference<>();
        AdminService service = serviceRespondingWith(requestRef,
                "{\"models\":[{\"name\":\"models/gemini-2.5-pro\"},{\"name\":\"gemini-2.5-flash\"}]}");

        List<String> models = service.fetchUpstreamModels(
                "https://generativelanguage.googleapis.com", "key+with&chars", "GEMINI").block();

        ClientRequest request = requestRef.get();
        assertThat(request.url().getPath()).isEqualTo("/v1beta/models");
        assertThat(request.url().getRawQuery()).isEqualTo("key=key%2Bwith%26chars");
        assertThat(models).containsExactly("gemini-2.5-pro", "gemini-2.5-flash");
    }

    @Test
    void fetchUpstreamModels_doesNotTurnUpstreamErrorsIntoAnEmptyList() {
        WebClient webClient = WebClient.builder()
                .exchangeFunction(request -> Mono.just(ClientResponse.create(HttpStatus.UNAUTHORIZED)
                        .header("Content-Type", "application/json")
                        .body("{\"error\":{\"message\":\"invalid api key\"}}")
                        .build()))
                .build();
        AdminService service = new AdminService(null, null, null, null, null, null, webClient);

        assertThatThrownBy(() -> service.fetchUpstreamModels(
                "https://api.example.com", "bad-key", "OPENAI_CHAT").block())
                .hasMessageContaining("401");
    }

    private static AdminService serviceRespondingWith(AtomicReference<ClientRequest> requestRef,
                                                        String body) {
        WebClient webClient = WebClient.builder()
                .exchangeFunction(request -> {
                    requestRef.set(request);
                    return Mono.just(ClientResponse.create(HttpStatus.OK)
                            .header("Content-Type", "application/json")
                            .body(body)
                            .build());
                })
                .build();
        return new AdminService(null, null, null, null, null, null, webClient);
    }
}
