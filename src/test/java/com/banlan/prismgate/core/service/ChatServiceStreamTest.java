package com.banlan.prismgate.core.service;

import com.banlan.prismgate.admin.dto.SelectedChannel;
import com.banlan.prismgate.core.codec.CodecRegistry;
import com.banlan.prismgate.core.codec.impl.anthropic.AnthropicCodec;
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
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.http.codec.ServerSentEvent;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.netty.DisposableServer;
import reactor.netty.http.server.HttpServer;

import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class ChatServiceStreamTest {

    private DisposableServer upstream;

    @AfterEach
    void stopUpstream() {
        if (upstream != null) {
            upstream.disposeNow();
        }
    }

    @Test
    void anthropicPassthrough_streamsMoreThan256KiBWithoutOpenAiDoneMarker() {
        String text = "x".repeat(1024);
        Flux<String> chunks = Flux.range(0, 300)
                .map(i -> "event: content_block_delta\n"
                        + "data: {\"type\":\"content_block_delta\",\"index\":0,"
                        + "\"delta\":{\"type\":\"text_delta\",\"text\":\"" + text + "\"}}\n\n")
                .concatWithValues("event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n");
        upstream = HttpServer.create()
                .port(0)
                .route(routes -> routes.post("/v1/messages", (request, response) -> response
                        .status(200)
                        .header("Content-Type", MediaType.TEXT_EVENT_STREAM_VALUE)
                        .sendString(chunks)))
                .bindNow();

        Channel channel = new Channel();
        channel.setId(1L);
        channel.setProtocol(AnthropicCodec.PROTOCOL);
        channel.setBaseUrl("http://127.0.0.1:" + upstream.port());
        channel.setApiKey("upstream-key");
        ChannelService channelService = mock(ChannelService.class);
        when(channelService.listCandidates(eq("gateway-model"), any(), anyBoolean()))
                .thenReturn(Mono.just(List.of(new SelectedChannel(channel, "upstream-model"))));
        RateLimiter rateLimiter = mock(RateLimiter.class);
        when(rateLimiter.allow(1L)).thenReturn(Mono.just(true));
        when(rateLimiter.allowIp(any())).thenReturn(Mono.just(true));
        LogService logService = mock(LogService.class);
        when(logService.logStart(any(UsageLog.class))).thenReturn(Mono.just(1L));
        when(logService.logComplete(any(UsageLog.class))).thenReturn(Mono.empty());
        SettingService settingService = mock(SettingService.class);
        when(settingService.getBool("debug_log_enabled", false)).thenReturn(false);

        QuotaService quotaService = mock(QuotaService.class);
        when(quotaService.hasQuota(1L)).thenReturn(Mono.just(true));
        ChatService chatService = new ChatService(
                channelService,
                WebClient.builder().build(),
                new ObjectMapper(),
                mock(CodecRegistry.class),
                logService,
                mock(HealthService.class),
                mock(ResponseCache.class),
                mock(CacheKeyBuilder.class),
                rateLimiter,
                settingService,
                quotaService,
                new ChannelMetricsService(),
                mock(ChannelKeyService.class),
                mock(KeySelector.class),
                allowAllConcurrency());

        List<ServerSentEvent<String>> events = chatService.chatStream(
                        AnthropicCodec.PROTOCOL,
                        "{\"model\":\"gateway-model\",\"stream\":true}",
                        1L, "claude-cli", "127.0.0.1")
                .collectList()
                .block();

        assertThat(events).hasSize(301);
        assertThat(events).noneMatch(event -> "[DONE]".equals(event.data()));
        assertThat(events.get(events.size() - 1).event()).isEqualTo("message_stop");
    }

    @Test
    void anthropicPassthrough_capturesDebugLogForStreamingRequest() {
        String responseBody = "event: message_start\n"
                + "data: {\"type\":\"message_start\",\"message\":{\"usage\":{\"input_tokens\":2,\"cache_read_input_tokens\":253167,\"cache_creation_input_tokens\":5567,\"output_tokens\":0}}}\n\n"
                + "event: message_delta\n"
                + "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":3568}}\n\n"
                + "event: message_stop\n"
                + "data: {\"type\":\"message_stop\"}\n\n";
        AtomicReference<String> authorization = new AtomicReference<>();
        upstream = HttpServer.create()
                .port(0)
                .route(routes -> routes.post("/v1/messages", (request, response) -> {
                    authorization.set(request.requestHeaders().get("Authorization"));
                    return response.status(200)
                            .header("Content-Type", MediaType.TEXT_EVENT_STREAM_VALUE)
                            .header("X-Debug-Trace", "trace-123")
                            .sendString(Mono.just(responseBody));
                }))
                .bindNow();

        Channel channel = new Channel();
        channel.setId(1L);
        channel.setProtocol(AnthropicCodec.PROTOCOL);
        channel.setBaseUrl("http://127.0.0.1:" + upstream.port());
        channel.setApiKey("upstream-key");
        ChannelService channelService = mock(ChannelService.class);
        when(channelService.listCandidates(eq("gateway-model"), any(), anyBoolean()))
                .thenReturn(Mono.just(List.of(new SelectedChannel(channel, "upstream-model"))));
        RateLimiter rateLimiter = mock(RateLimiter.class);
        when(rateLimiter.allow(1L)).thenReturn(Mono.just(true));
        when(rateLimiter.allowIp(any())).thenReturn(Mono.just(true));
        LogService logService = mock(LogService.class);
        when(logService.logStart(any(UsageLog.class))).thenReturn(Mono.just(42L));
        when(logService.logComplete(any(UsageLog.class))).thenReturn(Mono.empty());
        SettingService settingService = mock(SettingService.class);
        when(settingService.getBool("debug_log_enabled", false)).thenReturn(true);

        QuotaService quotaService = mock(QuotaService.class);
        when(quotaService.hasQuota(1L)).thenReturn(Mono.just(true));
        ChatService chatService = new ChatService(
                channelService,
                WebClient.builder().build(),
                new ObjectMapper(),
                mock(CodecRegistry.class),
                logService,
                mock(HealthService.class),
                mock(ResponseCache.class),
                mock(CacheKeyBuilder.class),
                rateLimiter,
                settingService,
                quotaService,
                new ChannelMetricsService(),
                mock(ChannelKeyService.class),
                mock(KeySelector.class),
                allowAllConcurrency());

        HttpHeaders clientHeaders = new HttpHeaders();
        clientHeaders.set("User-Agent", "claude-code/2.1.196 (cli)");
        clientHeaders.set("X-Stainless-Runtime", "node");
        clientHeaders.set("X-Stainless-Runtime-Version", "v24.17.0");

        chatService.chatStream(
                        AnthropicCodec.PROTOCOL,
                        "{\"model\":\"gateway-model\",\"stream\":true}",
                        1L, "claude-cli", "127.0.0.1", clientHeaders)
                .collectList()
                .block();

        ArgumentCaptor<UsageLog> captor = ArgumentCaptor.forClass(UsageLog.class);
        verify(logService, atLeastOnce()).logComplete(captor.capture());
        UsageLog completed = captor.getAllValues().get(captor.getAllValues().size() - 1);
        assertThat(completed.getDebugLog()).isNotNull();
        assertThat(completed.getPromptTokens()).isEqualTo(258736);
        assertThat(completed.getCompletionTokens()).isEqualTo(3568);
        assertThat(completed.getTotalTokens()).isEqualTo(262304);
        assertThat(completed.getCacheReadTokens()).isEqualTo(253167);
        assertThat(completed.getCacheWriteTokens()).isEqualTo(5567);
        assertThat(new String(completed.getDebugLog().getReqBody()))
                .contains("\"model\":\"upstream-model\"");
        assertThat(new String(completed.getDebugLog().getRespBody()))
                .contains("message_start")
                .contains("message_stop");
        assertThat(completed.getDebugLog().getReqHeaders())
                .containsIgnoringCase("content-type")
                .containsIgnoringCase("x-api-key")
                .contains("claude-code/2.1.196 (cli)")
                .containsIgnoringCase("x-stainless-runtime")
                .contains("v24.17.0")
                .doesNotContain("upstream-key");
        assertThat(completed.getDebugLog().getRespHeaders())
                .containsIgnoringCase("content-type")
                .containsIgnoringCase("x-debug-trace")
                .contains("trace-123");
        assertThat(authorization.get()).isEqualTo("Bearer upstream-key");
    }

    @Test
    void anthropicPassthrough_keepsUpstreamStatusInDebugLogWhenGatewayMapsError() {
        upstream = HttpServer.create()
                .port(0)
                .route(routes -> routes.post("/v1/messages", (request, response) -> response
                        .status(500)
                        .header("Content-Type", MediaType.APPLICATION_JSON_VALUE)
                        .sendString(Mono.just("{\"error\":\"upstream failed\"}"))))
                .bindNow();

        Channel channel = new Channel();
        channel.setId(1L);
        channel.setProtocol(AnthropicCodec.PROTOCOL);
        channel.setBaseUrl("http://127.0.0.1:" + upstream.port());
        channel.setApiKey("upstream-key");
        ChannelService channelService = mock(ChannelService.class);
        when(channelService.listCandidates(eq("gateway-model"), any(), anyBoolean()))
                .thenReturn(Mono.just(List.of(new SelectedChannel(channel, "upstream-model"))));
        RateLimiter rateLimiter = mock(RateLimiter.class);
        when(rateLimiter.allow(1L)).thenReturn(Mono.just(true));
        when(rateLimiter.allowIp(any())).thenReturn(Mono.just(true));
        LogService logService = mock(LogService.class);
        when(logService.logStart(any(UsageLog.class))).thenReturn(Mono.just(77L));
        when(logService.logComplete(any(UsageLog.class))).thenReturn(Mono.empty());
        SettingService settingService = mock(SettingService.class);
        when(settingService.getBool("debug_log_enabled", false)).thenReturn(true);

        QuotaService quotaService = mock(QuotaService.class);
        when(quotaService.hasQuota(1L)).thenReturn(Mono.just(true));
        ChatService chatService = new ChatService(
                channelService,
                WebClient.builder().build(),
                new ObjectMapper(),
                mock(CodecRegistry.class),
                logService,
                mock(HealthService.class),
                mock(ResponseCache.class),
                mock(CacheKeyBuilder.class),
                rateLimiter,
                settingService,
                quotaService,
                new ChannelMetricsService(),
                mock(ChannelKeyService.class),
                mock(KeySelector.class),
                allowAllConcurrency());

        assertThatThrownBy(() -> chatService.chatStream(
                        AnthropicCodec.PROTOCOL,
                        "{\"model\":\"gateway-model\",\"stream\":true}",
                        1L, "claude-cli", "127.0.0.1")
                .collectList()
                .block())
                .isInstanceOf(RuntimeException.class);

        ArgumentCaptor<UsageLog> captor = ArgumentCaptor.forClass(UsageLog.class);
        verify(logService, atLeastOnce()).logComplete(captor.capture());
        UsageLog completed = captor.getAllValues().get(captor.getAllValues().size() - 1);
        assertThat(completed.getStatusCode()).isEqualTo(502);
        assertThat(completed.getDebugLog()).isNotNull();
        assertThat(completed.getDebugLog().getRespStatus()).isEqualTo(500);
        assertThat(completed.getDebugLog().getRespHeaders()).contains("application/json");
    }

    private static ConcurrencyGuard allowAllConcurrency() {
        ConcurrencyGuard guard = mock(ConcurrencyGuard.class);
        when(guard.tryAcquire(any())).thenReturn(true);
        return guard;
    }
}
