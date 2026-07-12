package com.banlan.llmgateway.core.service;

import com.banlan.llmgateway.admin.dto.SelectedChannel;
import com.banlan.llmgateway.core.codec.CodecRegistry;
import com.banlan.llmgateway.core.codec.impl.anthropic.AnthropicCodec;
import com.banlan.llmgateway.gateway.resilience.CacheKeyBuilder;
import com.banlan.llmgateway.gateway.resilience.HealthService;
import com.banlan.llmgateway.gateway.resilience.QuotaService;
import com.banlan.llmgateway.gateway.resilience.RateLimiter;
import com.banlan.llmgateway.gateway.resilience.ResponseCache;
import com.banlan.llmgateway.gateway.resilience.SettingService;
import com.banlan.llmgateway.infra.entity.Channel;
import com.banlan.llmgateway.infra.entity.UsageLog;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Mono;
import reactor.netty.DisposableServer;
import reactor.netty.http.server.HttpServer;
import reactor.test.StepVerifier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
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

        Channel channel = new Channel();
        channel.setId(10L);
        channel.setProtocol(AnthropicCodec.PROTOCOL);
        channel.setBaseUrl("http://127.0.0.1:" + upstream.port());
        channel.setApiKey("upstream-key");
        ChannelService channelService = mock(ChannelService.class);
        when(channelService.selectByModel("gateway-model"))
                .thenReturn(Mono.just(new SelectedChannel(channel, "upstream-model")));
        RateLimiter rateLimiter = mock(RateLimiter.class);
        when(rateLimiter.allow(1L)).thenReturn(Mono.just(true));
        QuotaService quotaService = mock(QuotaService.class);
        when(quotaService.hasQuota(1L)).thenReturn(Mono.just(true));
        LogService logService = mock(LogService.class);
        when(logService.logStart(any(UsageLog.class))).thenReturn(Mono.just(430L));
        when(logService.logComplete(any(UsageLog.class))).thenReturn(Mono.empty());
        SettingService settingService = mock(SettingService.class);
        when(settingService.getBool("debug_log_enabled", false)).thenReturn(false);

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
                quotaService);

        StepVerifier.create(chatService.chatNonStream(
                        AnthropicCodec.PROTOCOL,
                        "{\"model\":\"gateway-model\"}",
                        1L, "claude-code", "127.0.0.1"))
                .thenAwait(java.time.Duration.ofMillis(200))
                .thenCancel()
                .verify();

        ArgumentCaptor<UsageLog> captor = ArgumentCaptor.forClass(UsageLog.class);
        verify(logService).logComplete(captor.capture());
        assertThat(captor.getValue().getId()).isEqualTo(430L);
        assertThat(captor.getValue().getStatus()).isZero();
        assertThat(captor.getValue().getStatusCode()).isEqualTo(499);
        assertThat(captor.getValue().getMessage()).contains("cancelled");
    }
}
