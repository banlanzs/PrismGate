package com.banlan.prismgate.admin.service;

import com.banlan.prismgate.core.codec.CodecRegistry;
import com.banlan.prismgate.core.codec.impl.openai.OpenAIChatCodec;
import com.banlan.prismgate.core.router.ChannelKeyService;
import com.banlan.prismgate.core.service.LogService;
import com.banlan.prismgate.gateway.resilience.SettingService;
import com.banlan.prismgate.infra.entity.Channel;
import com.banlan.prismgate.infra.entity.UsageLog;
import com.banlan.prismgate.infra.mapper.ChannelMapper;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.http.MediaType;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Mono;
import reactor.netty.DisposableServer;
import reactor.netty.http.server.HttpServer;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class ChannelTestServiceTest {

    private DisposableServer upstream;

    @AfterEach
    void stopUpstream() {
        if (upstream != null) {
            upstream.disposeNow();
        }
    }

    @Test
    void successfulChannelTest_usesTheSameGlobalDebugSwitch() {
        upstream = HttpServer.create()
                .port(0)
                .route(routes -> routes.post("/v1/chat/completions", (request, response) -> response
                        .status(200)
                        .header("Content-Type", MediaType.APPLICATION_JSON_VALUE)
                        .header("X-Debug-Trace", "channel-test")
                        .sendString(Mono.just("{\"choices\":[]}"))))
                .bindNow();

        Channel channel = new Channel();
        channel.setId(12L);
        channel.setName("test-channel");
        channel.setProtocol(OpenAIChatCodec.PROTOCOL);
        channel.setBaseUrl("http://127.0.0.1:" + upstream.port());
        channel.setApiKey("upstream-key");
        ChannelMapper channelMapper = mock(ChannelMapper.class);
        when(channelMapper.selectById(12L)).thenReturn(channel);
        ChannelKeyService keyService = mock(ChannelKeyService.class);
        when(keyService.listEnabled(12L)).thenReturn(List.of());
        when(keyService.listByChannel(12L)).thenReturn(List.of());
        CodecRegistry codecs = mock(CodecRegistry.class);
        when(codecs.req(OpenAIChatCodec.PROTOCOL)).thenReturn(new OpenAIChatCodec(new ObjectMapper()));
        LogService logService = mock(LogService.class);
        when(logService.logStart(any(UsageLog.class))).thenReturn(Mono.just(501L));
        when(logService.logComplete(any(UsageLog.class))).thenReturn(Mono.empty());
        SettingService settings = mock(SettingService.class);
        when(settings.getBool("debug_log_enabled", false)).thenReturn(true);

        ChannelTestService service = new ChannelTestService(
                channelMapper, keyService, codecs, WebClient.builder().build(), logService, settings);

        assertThat(service.test(12L, "upstream-model", "hello").block())
                .containsEntry("success", true);

        ArgumentCaptor<UsageLog> captor = ArgumentCaptor.forClass(UsageLog.class);
        verify(logService, atLeastOnce()).logComplete(captor.capture());
        UsageLog completed = captor.getAllValues().getLast();
        assertThat(completed.getStatus()).isEqualTo(1);
        assertThat(completed.getDebugLog()).isNotNull();
        assertThat(completed.getDebugLog().getReqUrl()).contains("/v1/chat/completions");
        assertThat(completed.getDebugLog().getRespHeaders())
                .containsIgnoringCase("x-debug-trace")
                .contains("channel-test");
    }
}
