package com.banlan.prismgate.core.service;

import com.banlan.prismgate.admin.dto.SelectedChannel;
import com.banlan.prismgate.core.codec.CodecRegistry;
import com.banlan.prismgate.core.codec.impl.openai.OpenAIChatCodec;
import com.banlan.prismgate.core.codec.impl.openai.OpenAIResponsesCodec;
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
import org.springframework.http.MediaType;
import org.springframework.http.codec.ServerSentEvent;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.netty.DisposableServer;
import reactor.netty.http.server.HttpServer;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * 上游 HTTP 200 但内容是错误（流内 error 事件 / 错误 body）必须记失败，不能当成功。
 */
class ChatServiceUpstreamErrorPayloadTest {

    private static final String CAPACITY_ERROR =
            "The model is currently at capacity due to high demand. Please try again in a few minutes.";
    private static final String ERROR_BODY =
            "{\"error\":{\"message\":\"" + CAPACITY_ERROR + "\",\"type\":\"server_error\",\"code\":null}}";

    private DisposableServer upstream;
    private final HealthService healthService = mock(HealthService.class);
    private final LogService logService = mock(LogService.class);

    @AfterEach
    void stopUpstream() {
        if (upstream != null) {
            upstream.disposeNow();
        }
    }

    // ==================== 流式 ====================

    @Test
    void crossProtocolStream_marksFailureWhenUpstreamReturnsErrorEventWith200() {
        // 复现线上日志 31887：OPENAI_CHAT -> OPENAI_RESPONSES，上游 200 但只吐一个 error 事件
        String body = "event: error\n"
                + "data: {\"code\":null,\"message\":\"" + CAPACITY_ERROR
                + "\",\"param\":null,\"sequence_number\":0,\"type\":\"error\"}\n\n";
        upstream = startUpstream("/v1/responses", MediaType.TEXT_EVENT_STREAM_VALUE, Mono.just(body));

        ChatService chatService = newChatService(OpenAIResponsesCodec.PROTOCOL);

        assertThatThrownBy(() -> chatService.chatStream(
                        OpenAIChatCodec.PROTOCOL,
                        "{\"model\":\"gateway-model\",\"stream\":true}",
                        1L, "opencode", "127.0.0.1")
                .collectList()
                .block())
                .isInstanceOf(RuntimeException.class);

        assertUpstreamFailureRecorded();
    }

    @Test
    void passthroughStream_marksFailureWhenUpstreamReturnsErrorPayloadWith200() {
        upstream = startUpstream("/v1/chat/completions", MediaType.TEXT_EVENT_STREAM_VALUE,
                Mono.just("data: " + ERROR_BODY + "\n\n"));

        ChatService chatService = newChatService(OpenAIChatCodec.PROTOCOL);

        assertThatThrownBy(() -> chatService.chatStream(
                        OpenAIChatCodec.PROTOCOL,
                        "{\"model\":\"gateway-model\",\"stream\":true}",
                        1L, "opencode", "127.0.0.1")
                .collectList()
                .block())
                .isInstanceOf(RuntimeException.class);

        assertUpstreamFailureRecorded();
    }

    @Test
    void passthroughStream_keepsSuccessWhenModelTextMentionsError() {
        // 正文里出现 "error" 字样不能被误判为上游故障
        String chunk1 = "data: {\"id\":\"chatcmpl-1\",\"choices\":[{\"delta\":"
                + "{\"content\":\"handle the \\\"error\\\" case\"},\"index\":0}]}\n\n";
        String chunk2 = "data: {\"id\":\"chatcmpl-1\",\"choices\":[{\"delta\":{},\"finish_reason\":\"stop\","
                + "\"index\":0}],\"usage\":{\"prompt_tokens\":2,\"completion_tokens\":3,\"total_tokens\":5}}\n\n";
        upstream = startUpstream("/v1/chat/completions", MediaType.TEXT_EVENT_STREAM_VALUE,
                Flux.just(chunk1, chunk2));

        ChatService chatService = newChatService(OpenAIChatCodec.PROTOCOL);

        List<ServerSentEvent<String>> events = chatService.chatStream(
                        OpenAIChatCodec.PROTOCOL,
                        "{\"model\":\"gateway-model\",\"stream\":true}",
                        1L, "opencode", "127.0.0.1")
                .collectList()
                .block();

        assertThat(events).hasSize(3);
        assertThat(events.get(0).data()).contains("error");
        assertThat(events.get(2).data()).isEqualTo("[DONE]");

        UsageLog completed = lastCompletedLog();
        assertThat(completed.getStatus()).isEqualTo(1);
        assertThat(completed.getTotalTokens()).isEqualTo(5);
        verify(healthService, atLeastOnce()).recordSuccess(any(Channel.class));
    }

    // ==================== 非流式 ====================

    @Test
    void passthroughNonStream_marksFailureWhenUpstreamReturnsErrorBodyWith200() {
        upstream = startUpstream("/v1/chat/completions", MediaType.APPLICATION_JSON_VALUE, Mono.just(ERROR_BODY));

        ChatService chatService = newChatService(OpenAIChatCodec.PROTOCOL);

        assertThatThrownBy(() -> chatService.chatNonStream(
                        OpenAIChatCodec.PROTOCOL,
                        "{\"model\":\"gateway-model\"}",
                        1L, "opencode", "127.0.0.1")
                .block())
                .isInstanceOf(RuntimeException.class);

        assertUpstreamFailureRecorded();
    }

    @Test
    void crossProtocolNonStream_marksFailureWhenUpstreamReturnsErrorBodyWith200() {
        upstream = startUpstream("/v1/responses", MediaType.APPLICATION_JSON_VALUE, Mono.just(ERROR_BODY));

        ChatService chatService = newChatService(OpenAIResponsesCodec.PROTOCOL);

        assertThatThrownBy(() -> chatService.chatNonStream(
                        OpenAIChatCodec.PROTOCOL,
                        "{\"model\":\"gateway-model\"}",
                        1L, "opencode", "127.0.0.1")
                .block())
                .isInstanceOf(RuntimeException.class);

        assertUpstreamFailureRecorded();
    }

    @Test
    void passthroughNonStream_keepsSuccessWhenModelTextMentionsError() {
        String body = "{\"id\":\"chatcmpl-1\",\"object\":\"chat.completion\",\"choices\":[{\"index\":0,"
                + "\"message\":{\"role\":\"assistant\",\"content\":\"handle the \\\"error\\\" case\"},"
                + "\"finish_reason\":\"stop\"}],"
                + "\"usage\":{\"prompt_tokens\":2,\"completion_tokens\":3,\"total_tokens\":5}}";
        upstream = startUpstream("/v1/chat/completions", MediaType.APPLICATION_JSON_VALUE, Mono.just(body));

        ChatService chatService = newChatService(OpenAIChatCodec.PROTOCOL);

        String response = chatService.chatNonStream(
                        OpenAIChatCodec.PROTOCOL,
                        "{\"model\":\"gateway-model\"}",
                        1L, "opencode", "127.0.0.1")
                .block();

        assertThat(response).contains("handle the");

        UsageLog completed = lastCompletedLog();
        assertThat(completed.getStatus()).isEqualTo(1);
        assertThat(completed.getTotalTokens()).isEqualTo(5);
        verify(healthService, atLeastOnce()).recordSuccess(any(Channel.class));
    }

    // ==================== helpers ====================

    private void assertUpstreamFailureRecorded() {
        UsageLog completed = lastCompletedLog();
        assertThat(completed.getStatus()).isZero();
        assertThat(completed.getStatusCode()).isEqualTo(502);
        verify(healthService).recordFailure(1L, 502);
        verify(healthService, never()).recordSuccess(any(Channel.class));
    }

    private DisposableServer startUpstream(String path, String contentType,
                                           org.reactivestreams.Publisher<String> body) {
        return HttpServer.create()
                .port(0)
                .route(routes -> routes.post(path, (request, response) -> response
                        .status(200)
                        .header("Content-Type", contentType)
                        .sendString(Flux.from(body))))
                .bindNow();
    }

    private ChatService newChatService(String egressProtocol) {
        Channel channel = new Channel();
        channel.setId(1L);
        channel.setProtocol(egressProtocol);
        channel.setBaseUrl("http://127.0.0.1:" + upstream.port());
        channel.setApiKey("upstream-key");
        ChannelService channelService = mock(ChannelService.class);
        when(channelService.listCandidates(eq("gateway-model"), any(), anyBoolean()))
                .thenReturn(Mono.just(List.of(new SelectedChannel(channel, "upstream-model"))));

        RateLimiter rateLimiter = mock(RateLimiter.class);
        when(rateLimiter.allow(1L)).thenReturn(Mono.just(true));
        when(rateLimiter.allowIp(any(), any())).thenReturn(Mono.just(true));
        when(logService.logStart(any(UsageLog.class))).thenReturn(Mono.just(31887L));
        when(logService.logComplete(any(UsageLog.class))).thenReturn(Mono.empty());
        SettingService settingService = mock(SettingService.class);
        when(settingService.getBool(DebugLogPolicy.ENABLED_KEY, false)).thenReturn(false);
        when(healthService.isChannelLevelFailure(any())).thenAnswer(invocation -> {
            Integer code = invocation.getArgument(0);
            return code != null && code >= 500;
        });
        QuotaService quotaService = mock(QuotaService.class);
        when(quotaService.hasQuota(1L)).thenReturn(Mono.just(true));
        when(quotaService.hasRequestQuota(1L)).thenReturn(Mono.just(true));

        ObjectMapper mapper = new ObjectMapper();
        OpenAIChatCodec chatCodec = new OpenAIChatCodec(mapper);
        OpenAIResponsesCodec responsesCodec = new OpenAIResponsesCodec(mapper);
        CodecRegistry registry = new CodecRegistry(
                List.of(chatCodec, responsesCodec),
                List.of(chatCodec, responsesCodec),
                List.of(chatCodec, responsesCodec));

        ConcurrencyGuard guard = mock(ConcurrencyGuard.class);
        when(guard.acquire(any(), any())).thenReturn("permit");
        return new ChatService(
                channelService,
                WebClient.builder().build(),
                mapper,
                registry,
                logService,
                healthService,
                mock(ResponseCache.class),
                mock(CacheKeyBuilder.class),
                rateLimiter,
                settingService,
                quotaService,
                new ChannelMetricsService(),
                mock(ChannelKeyService.class),
                mock(KeySelector.class),
                guard);
    }

    private UsageLog lastCompletedLog() {
        ArgumentCaptor<UsageLog> captor = ArgumentCaptor.forClass(UsageLog.class);
        verify(logService, atLeastOnce()).logComplete(captor.capture());
        return captor.getAllValues().get(captor.getAllValues().size() - 1);
    }
}
