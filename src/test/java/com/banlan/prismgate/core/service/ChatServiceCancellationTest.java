package com.banlan.prismgate.core.service;

import com.banlan.prismgate.admin.dto.SelectedChannel;
import com.banlan.prismgate.core.codec.CodecRegistry;
import com.banlan.prismgate.core.codec.impl.anthropic.AnthropicCodec;
import com.banlan.prismgate.gateway.resilience.CacheKeyBuilder;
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
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Mono;
import reactor.netty.DisposableServer;
import reactor.netty.http.server.HttpServer;
import reactor.test.StepVerifier;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class ChatServiceCancellationTest {

    private DisposableServer upstream;

    @AfterEach
    void stopUpstream() {
        if (upstream != null) {
            upstream.disposeNow();
        }
    }

    @Test
    void nonStreamCancellation_marksProcessingLogAsFailed() {
        upstream = HttpServer.create()
                .port(0)
                .route(routes -> routes.post("/v1/messages",
                        (request, response) -> response.sendString(Mono.never())))
                .bindNow();

        ChatService chatService = newChatServiceWithUpstream(upstream.port(), 430L);
        StepVerifier.create(chatService.chatNonStream(
                        AnthropicCodec.PROTOCOL,
                        "{\"model\":\"gateway-model\"}",
                        1L, "claude-code", "127.0.0.1"))
                .thenAwait(java.time.Duration.ofMillis(200))
                .thenCancel()
                .verify();

        ArgumentCaptor<UsageLog> captor = ArgumentCaptor.forClass(UsageLog.class);
        verify(chatServiceLogService).logComplete(captor.capture());
        assertThat(captor.getValue().getId()).isEqualTo(430L);
        assertThat(captor.getValue().getStatus()).isZero();
        // 上游从未响应（Mono.never）→ 记 499
        assertThat(captor.getValue().getStatusCode()).isEqualTo(499);
        assertThat(captor.getValue().getMessage()).contains("cancelled");
    }

    @Test
    void upstreamError_recordsCorrectStatusCode() {
        // 上游返回完整 500 响应（非 cancel，验证 onErrorResume 正确记录错误码）
        upstream = HttpServer.create()
                .port(0)
                .route(routes -> routes.post("/v1/messages",
                        (request, response) -> response.status(500)
                                .header("Content-Type", "application/json")
                                .sendString(Mono.just("{\"error\":\"internal\"}"))))
                .bindNow();

        ChatService chatService = newChatServiceWithUpstream(upstream.port(), 431L);
        StepVerifier.create(chatService.chatNonStream(
                        AnthropicCodec.PROTOCOL,
                        "{\"model\":\"gateway-model\"}",
                        1L, "claude-code", "127.0.0.1"))
                .expectError()
                .verify();

        ArgumentCaptor<UsageLog> captor = ArgumentCaptor.forClass(UsageLog.class);
        verify(chatServiceLogService).logComplete(captor.capture());
        assertThat(captor.getValue().getId()).isEqualTo(431L);
        assertThat(captor.getValue().getStatus()).isZero();
        assertThat(captor.getValue().getStatusCode()).isEqualTo(500);
        assertThat(captor.getValue().getMessage()).contains("500");
    }

    private LogService chatServiceLogService;
    private HealthService chatServiceHealthService;

    private ChatService newChatServiceWithUpstream(int upstreamPort, long logId) {
        Channel channel = new Channel();
        channel.setId(10L);
        channel.setProtocol(AnthropicCodec.PROTOCOL);
        channel.setBaseUrl("http://127.0.0.1:" + upstreamPort);
        channel.setApiKey("upstream-key");
        ChannelService channelService = mock(ChannelService.class);
        when(channelService.listCandidates(eq("gateway-model"), any(), anyBoolean()))
                .thenReturn(Mono.just(List.of(new SelectedChannel(channel, "upstream-model"))));
        when(channelService.selectByModel(eq("gateway-model"), any()))
                .thenReturn(Mono.just(new SelectedChannel(channel, "upstream-model")));
        RateLimiter rateLimiter = mock(RateLimiter.class);
        when(rateLimiter.allow(1L)).thenReturn(Mono.just(true));
        when(rateLimiter.allowIp(any(), any())).thenReturn(Mono.just(true));
        QuotaService quotaService = mock(QuotaService.class);
        when(quotaService.hasQuota(1L)).thenReturn(Mono.just(true));
        when(quotaService.hasRequestQuota(1L)).thenReturn(Mono.just(true));
        chatServiceLogService = mock(LogService.class);
        when(chatServiceLogService.logStart(any(UsageLog.class))).thenReturn(Mono.just(logId));
        when(chatServiceLogService.logComplete(any(UsageLog.class))).thenReturn(Mono.empty());
        SettingService settingService = mock(SettingService.class);
        when(settingService.getBool("debug_log_enabled", false)).thenReturn(false);
        chatServiceHealthService = mock(HealthService.class);
        return new ChatService(
                channelService,
                WebClient.builder().build(),
                new ObjectMapper(),
                mock(CodecRegistry.class),
                chatServiceLogService,
                chatServiceHealthService,
                mock(ResponseCache.class),
                mock(CacheKeyBuilder.class),
                rateLimiter,
                settingService,
                quotaService,
                new com.banlan.prismgate.core.router.ChannelMetricsService(),
                mock(com.banlan.prismgate.core.router.ChannelKeyService.class),
                mock(com.banlan.prismgate.core.router.KeySelector.class),
                allowAllConcurrency());
    }

    private static com.banlan.prismgate.gateway.resilience.ConcurrencyGuard allowAllConcurrency() {
        var guard = mock(com.banlan.prismgate.gateway.resilience.ConcurrencyGuard.class);
        when(guard.acquire(any(), any())).thenReturn("permit");
        return guard;
    }
}
