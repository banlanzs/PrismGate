package com.banlan.prismgate.infra.metrics;

import com.banlan.prismgate.core.router.ChannelKeyService;
import com.banlan.prismgate.core.router.ChannelMetricsService;
import com.banlan.prismgate.gateway.resilience.ResponseCache;
import io.micrometer.core.instrument.FunctionCounter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.binder.MeterBinder;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;

/**
 * 将已有进程内统计映射为 Micrometer 指标。
 *
 * <p>只读取 Caffeine/原子统计，不在请求线程执行数据库或 Redis 操作。
 */
@Component
@RequiredArgsConstructor
public class GatewayMetricsBinder implements MeterBinder {

    private final ResponseCache responseCache;
    private final ChannelKeyService channelKeyService;
    private final ChannelMetricsService channelMetricsService;

    @Override
    public void bindTo(MeterRegistry registry) {
        FunctionCounter.builder("prismgate.response.cache.requests", responseCache,
                        cache -> cache.stats().requestCount())
                .description("Response cache lookups")
                .register(registry);
        FunctionCounter.builder("prismgate.response.cache.hits", responseCache,
                        cache -> cache.stats().hitCount())
                .description("Response cache hits")
                .register(registry);
        FunctionCounter.builder("prismgate.response.cache.evictions", responseCache,
                        cache -> cache.stats().evictionCount())
                .description("Response cache evictions")
                .register(registry);
        Gauge.builder("prismgate.response.cache.hit.rate", responseCache,
                        cache -> cache.stats().hitRate())
                .description("Response cache hit rate")
                .register(registry);
        Gauge.builder("prismgate.response.cache.size", responseCache,
                        ResponseCache::estimatedSize)
                .description("Response cache entries")
                .register(registry);

        FunctionCounter.builder("prismgate.channel.key.cache.requests", channelKeyService,
                        service -> service.enabledKeysCacheStats().requestCount())
                .description("Enabled channel key cache lookups")
                .register(registry);
        FunctionCounter.builder("prismgate.channel.key.cache.hits", channelKeyService,
                        service -> service.enabledKeysCacheStats().hitCount())
                .description("Enabled channel key cache hits")
                .register(registry);
        Gauge.builder("prismgate.channel.key.cache.size", channelKeyService,
                        ChannelKeyService::enabledKeysCacheSize)
                .description("Enabled channel key cache entries")
                .register(registry);

        Gauge.builder("prismgate.channel.inflight", channelMetricsService,
                        ChannelMetricsService::totalInflight)
                .description("In-flight upstream channel requests")
                .register(registry);
        FunctionCounter.builder("prismgate.channel.samples", channelMetricsService,
                        service -> service.totalSamples())
                .description("Channel routing samples")
                .register(registry);
        Gauge.builder("prismgate.channel.ewma.latency", channelMetricsService,
                        ChannelMetricsService::averageEwmaLatencyMs)
                .description("Average channel EWMA latency in milliseconds")
                .register(registry);
        Gauge.builder("prismgate.channel.ewma.ttft", channelMetricsService,
                        ChannelMetricsService::averageEwmaTtftMs)
                .description("Average channel EWMA TTFT in milliseconds")
                .register(registry);
    }
}
