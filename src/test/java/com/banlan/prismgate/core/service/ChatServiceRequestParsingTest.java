package com.banlan.prismgate.core.service;

import com.banlan.prismgate.admin.dto.SelectedChannel;
import com.banlan.prismgate.core.codec.CodecRegistry;
import com.banlan.prismgate.core.codec.RequestCodec;
import com.banlan.prismgate.core.codec.ResponseCodec;
import com.banlan.prismgate.core.codec.impl.anthropic.AnthropicCodec;
import com.banlan.prismgate.core.codec.impl.openai.OpenAIChatCodec;
import com.banlan.prismgate.core.ir.UnifiedChatRequest;
import com.banlan.prismgate.core.ir.UnifiedChatResponse;
import com.banlan.prismgate.core.ir.UnifiedContent;
import com.banlan.prismgate.core.ir.UnifiedMessage;
import com.banlan.prismgate.core.router.ChannelKeyService;
import com.banlan.prismgate.core.router.ChannelMetricsService;
import com.banlan.prismgate.core.router.KeySelector;
import com.banlan.prismgate.gateway.resilience.CacheKeyBuilder;
import com.banlan.prismgate.gateway.resilience.ConcurrencyGuard;
import com.banlan.prismgate.gateway.resilience.HealthService;
import com.banlan.prismgate.gateway.resilience.QuotaService;
import com.banlan.prismgate.gateway.resilience.RateLimiter;
import com.banlan.prismgate.gateway.resilience.ResponseCache;
import com.banlan.prismgate.gateway.resilience.SettingService;
import com.banlan.prismgate.infra.entity.Channel;
import com.banlan.prismgate.infra.entity.UsageLog;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.http.codec.ServerSentEvent;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Mono;
import reactor.netty.DisposableServer;
import reactor.netty.http.server.HttpServer;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isA;
import static org.mockito.ArgumentMatchers.nullable;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class ChatServiceRequestParsingTest {

    private DisposableServer upstream;

    @AfterEach
    void stopUpstream() {
        if (upstream != null) {
            upstream.disposeNow();
        }
    }

    @Test
    void crossProtocolRequest_decodesTheAlreadyParsedJsonTree() throws Exception {
        upstream = HttpServer.create()
                .port(0)
                .route(routes -> routes.post("/v1/messages", (request, response) -> response
                        .status(200)
                        .header("Content-Type", "application/json")
                        .sendString(Mono.just("{\"type\":\"message\"}"))))
                .bindNow();

        ObjectMapper objectMapper = spy(new ObjectMapper());
        CodecRegistry codecRegistry = mock(CodecRegistry.class);
        RequestCodec ingressCodec = mock(RequestCodec.class);
        RequestCodec egressCodec = mock(RequestCodec.class);
        ResponseCodec egressResponseCodec = mock(ResponseCodec.class);
        ResponseCodec ingressResponseCodec = mock(ResponseCodec.class);
        UnifiedChatRequest ir = UnifiedChatRequest.builder()
                .model("gateway-model")
                .messages(List.of(UnifiedMessage.builder().role("user")
                        .contents(List.of(UnifiedContent.builder().type("text").text("hi").build()))
                        .build()))
                .build();
        UnifiedChatResponse irResponse = UnifiedChatResponse.builder()
                .message(UnifiedMessage.builder().role("assistant")
                        .contents(List.of(UnifiedContent.builder().type("text").text("ok").build()))
                        .build())
                .build();
        when(codecRegistry.req(OpenAIChatCodec.PROTOCOL)).thenReturn(ingressCodec);
        when(codecRegistry.req(AnthropicCodec.PROTOCOL)).thenReturn(egressCodec);
        when(codecRegistry.resp(AnthropicCodec.PROTOCOL)).thenReturn(egressResponseCodec);
        when(codecRegistry.resp(OpenAIChatCodec.PROTOCOL)).thenReturn(ingressResponseCodec);
        when(ingressCodec.decode(any(JsonNode.class))).thenReturn(ir);
        when(egressCodec.encode(ir)).thenReturn("{\"model\":\"upstream-model\",\"messages\":[]}");
        when(egressResponseCodec.decodeUpstream(anyString())).thenReturn(irResponse);
        when(ingressResponseCodec.encodeClient(irResponse)).thenReturn(Map.of("ok", true));

        ChatService chatService = newChatService(
                AnthropicCodec.PROTOCOL, objectMapper, codecRegistry, upstream.port());
        String rawBody = "{\"model\":\"gateway-model\",\"messages\":[{\"role\":\"user\",\"content\":\"hi\"}]}";

        String response = chatService.chatNonStream(
                        OpenAIChatCodec.PROTOCOL, rawBody, 1L, "test-client", "127.0.0.1")
                .block();

        assertThat(response).contains("\"ok\":true");
        verify(objectMapper, times(1)).readTree(rawBody);
        verify(ingressCodec).decode(any(JsonNode.class));
        verify(ingressCodec, never()).decode(anyString());
    }

    @Test
    void openAiStreamPassthrough_buildsTheForwardBodyOnlyOnce() throws Exception {
        AtomicReference<String> forwardedBody = new AtomicReference<>();
        String sse = "data: {\"choices\":[{\"delta\":{\"content\":\"ok\"}}]}\\n\\n"
                + "data: [DONE]\\n\\n";
        upstream = HttpServer.create()
                .port(0)
                .route(routes -> routes.post("/v1/chat/completions", (request, response) ->
                        request.receive().aggregate().asString()
                                .flatMap(body -> {
                                    forwardedBody.set(body);
                                    return response.status(200)
                                            .header("Content-Type", "text/event-stream")
                                            .sendString(Mono.just(sse))
                                            .then();
                                })))
                .bindNow();

        ObjectMapper objectMapper = spy(new ObjectMapper());
        ChatService chatService = newChatService(
                OpenAIChatCodec.PROTOCOL, objectMapper, mock(CodecRegistry.class), upstream.port());
        String rawBody = "{\"model\":\"gateway-model\",\"stream\":true,\"messages\":[{\"role\":\"user\",\"content\":\"hi\"}]}";

        List<ServerSentEvent<String>> events = chatService.chatStream(
                        OpenAIChatCodec.PROTOCOL, rawBody, 1L, "test-client", "127.0.0.1")
                .collectList()
                .block();

        assertThat(events).isNotNull().isNotEmpty();
        JsonNode forwarded = new ObjectMapper().readTree(forwardedBody.get());
        assertThat(forwarded.path("model").asText()).isEqualTo("upstream-model");
        assertThat(forwarded.path("stream_options").path("include_usage").asBoolean()).isTrue();
        verify(objectMapper, times(1)).readTree(rawBody);
        verify(objectMapper, times(1)).writeValueAsString(isA(ObjectNode.class));
    }

    @Test
    void sameProtocolNonStreamRequest_capturesDebugLogWhenEnabled() {
        upstream = HttpServer.create()
                .port(0)
                .route(routes -> routes.post("/v1/chat/completions", (request, response) -> response
                        .status(200)
                        .header("Content-Type", "application/json")
                        .header("X-Debug-Trace", "client-request")
                        .sendString(Mono.just("{\"choices\":[],\"usage\":{\"prompt_tokens\":2,\"completion_tokens\":1,\"total_tokens\":3}}"))))
                .bindNow();

        Channel channel = new Channel();
        channel.setId(1L);
        channel.setProtocol(OpenAIChatCodec.PROTOCOL);
        channel.setBaseUrl("http://127.0.0.1:" + upstream.port());
        channel.setApiKey("upstream-key");
        ChannelService channelService = mock(ChannelService.class);
        when(channelService.listCandidates(eq("gateway-model"), any(), anyBoolean()))
                .thenReturn(Mono.just(List.of(new SelectedChannel(channel, "upstream-model"))));
        RateLimiter rateLimiter = mock(RateLimiter.class);
        when(rateLimiter.allow(1L)).thenReturn(Mono.just(true));
        when(rateLimiter.allowIp(any(), anyString())).thenReturn(Mono.just(true));
        QuotaService quotaService = mock(QuotaService.class);
        when(quotaService.hasQuota(1L)).thenReturn(Mono.just(true));
        when(quotaService.hasRequestQuota(1L)).thenReturn(Mono.just(true));
        LogService logService = mock(LogService.class);
        when(logService.logStart(any(UsageLog.class))).thenReturn(Mono.just(42L));
        when(logService.logComplete(any(UsageLog.class))).thenReturn(Mono.empty());
        SettingService settingService = mock(SettingService.class);
        when(settingService.getBool("debug_log_enabled", false)).thenReturn(true);
        KeySelector keySelector = mock(KeySelector.class);
        when(keySelector.selectForChannel(anyLong(), nullable(String.class))).thenReturn(Optional.empty());
        ConcurrencyGuard concurrencyGuard = mock(ConcurrencyGuard.class);
        when(concurrencyGuard.acquire(any(), anyString())).thenReturn("permit");
        HealthService healthService = mock(HealthService.class);
        ChatService chatService = new ChatService(
                channelService,
                WebClient.builder().build(),
                new ObjectMapper(),
                mock(CodecRegistry.class),
                logService,
                healthService,
                mock(ResponseCache.class),
                mock(CacheKeyBuilder.class),
                rateLimiter,
                settingService,
                quotaService,
                new ChannelMetricsService(),
                mock(ChannelKeyService.class),
                keySelector,
                concurrencyGuard);

        String response = chatService.chatNonStream(
                        OpenAIChatCodec.PROTOCOL,
                        "{\"model\":\"gateway-model\",\"messages\":[{\"role\":\"user\",\"content\":\"hi\"}]}",
                        1L, "test-client", "127.0.0.1")
                .block();

        assertThat(response).contains("\"total_tokens\":3");
        ArgumentCaptor<UsageLog> captor = ArgumentCaptor.forClass(UsageLog.class);
        verify(logService, atLeastOnce()).logComplete(captor.capture());
        UsageLog completed = captor.getAllValues().getLast();
        assertThat(completed.getDebugLog()).isNotNull();
        assertThat(new String(completed.getDebugLog().getReqBody()))
                .contains("\"model\":\"upstream-model\"");
        assertThat(new String(completed.getDebugLog().getRespBody()))
                .contains("\"total_tokens\":3");
        assertThat(completed.getDebugLog().getRespHeaders())
                .containsIgnoringCase("x-debug-trace")
                .contains("client-request");
        verify(healthService).recordSuccess(channel);
        verify(healthService, never()).recordSuccess(channel.getId());
    }

    private ChatService newChatService(String egressProtocol, ObjectMapper objectMapper,
                                       CodecRegistry codecRegistry, int upstreamPort) {
        Channel channel = new Channel();
        channel.setId(1L);
        channel.setProtocol(egressProtocol);
        channel.setBaseUrl("http://127.0.0.1:" + upstreamPort);
        channel.setApiKey("upstream-key");
        ChannelService channelService = mock(ChannelService.class);
        when(channelService.listCandidates(eq("gateway-model"), any(), anyBoolean()))
                .thenReturn(Mono.just(List.of(new SelectedChannel(channel, "upstream-model"))));
        RateLimiter rateLimiter = mock(RateLimiter.class);
        when(rateLimiter.allow(1L)).thenReturn(Mono.just(true));
        when(rateLimiter.allowIp(any(), anyString())).thenReturn(Mono.just(true));
        QuotaService quotaService = mock(QuotaService.class);
        when(quotaService.hasQuota(1L)).thenReturn(Mono.just(true));
        when(quotaService.hasRequestQuota(1L)).thenReturn(Mono.just(true));
        LogService logService = mock(LogService.class);
        when(logService.logStart(any(UsageLog.class))).thenReturn(Mono.just(1L));
        when(logService.logComplete(any(UsageLog.class))).thenReturn(Mono.empty());
        SettingService settingService = mock(SettingService.class);
        when(settingService.getBool("debug_log_enabled", false)).thenReturn(false);
        ResponseCache responseCache = mock(ResponseCache.class);
        when(responseCache.isEligible(any())).thenReturn(false);
        KeySelector keySelector = mock(KeySelector.class);
        when(keySelector.selectForChannel(anyLong(), nullable(String.class))).thenReturn(Optional.empty());
        ConcurrencyGuard concurrencyGuard = mock(ConcurrencyGuard.class);
        when(concurrencyGuard.acquire(any(), anyString())).thenReturn("permit");
        return new ChatService(
                channelService,
                WebClient.builder().build(),
                objectMapper,
                codecRegistry,
                logService,
                mock(HealthService.class),
                responseCache,
                mock(CacheKeyBuilder.class),
                rateLimiter,
                settingService,
                quotaService,
                new ChannelMetricsService(),
                mock(ChannelKeyService.class),
                keySelector,
                concurrencyGuard);
    }
}
