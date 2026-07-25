package com.banlan.prismgate.infra.metrics;

import com.banlan.prismgate.core.router.ChannelKeyService;
import com.banlan.prismgate.core.router.ChannelMetricsService;
import com.banlan.prismgate.gateway.resilience.ResponseCache;
import com.banlan.prismgate.infra.mapper.ChannelKeyMapper;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

class GatewayMetricsBinderTest {

    @Test
    void bindsExistingCacheAndChannelStatisticsWithoutDatabaseAccess() {
        ResponseCache responseCache = new ResponseCache();
        ChannelKeyService keyService = new ChannelKeyService(mock(ChannelKeyMapper.class),
                mock(com.banlan.prismgate.gateway.resilience.SettingService.class));
        ChannelMetricsService channelMetrics = new ChannelMetricsService();
        SimpleMeterRegistry registry = new SimpleMeterRegistry();

        new GatewayMetricsBinder(responseCache, keyService, channelMetrics).bindTo(registry);
        responseCache.get("missing");
        channelMetrics.acquire(1L);
        channelMetrics.recordSuccess(1L, 20, 5);

        assertThat(registry.get("prismgate.response.cache.requests").functionCounter().count())
                .isEqualTo(1);
        assertThat(registry.get("prismgate.channel.inflight").gauge().value()).isEqualTo(1);
        assertThat(registry.get("prismgate.channel.ewma.ttft").gauge().value()).isEqualTo(5);
    }
}
