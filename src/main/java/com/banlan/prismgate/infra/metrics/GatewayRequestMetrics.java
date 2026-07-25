package com.banlan.prismgate.infra.metrics;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.stereotype.Component;

import java.util.Locale;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 网关热链路的低基数分段指标。
 *
 * <p>只允许协议、流式标记和固定结果作为标签，避免把模型、Key、URL 等
 * 请求字段写入 Micrometer 标签导致时间序列无限增长。Timer 在首次使用时
 * 注册并缓存，后续请求不会重复构造 Meter。</p>
 */
@Component
public class GatewayRequestMetrics {

    private final MeterRegistry registry;
    private final ConcurrentMap<TimerKey, Timer> routeTimers = new ConcurrentHashMap<>();
    private final ConcurrentMap<TimerKey, Timer> upstreamTimers = new ConcurrentHashMap<>();
    private final ConcurrentMap<TimerKey, Timer> ttftTimers = new ConcurrentHashMap<>();
    private final ConcurrentMap<CounterKey, Counter> requestCounters = new ConcurrentHashMap<>();
    private final ConcurrentMap<String, Counter> rejectionCounters = new ConcurrentHashMap<>();
    private final AtomicInteger inflight = new AtomicInteger();

    public GatewayRequestMetrics(MeterRegistry registry) {
        this.registry = registry;
        Gauge.builder("prismgate.gateway.inflight", inflight, AtomicInteger::get)
                .description("Gateway requests currently in the route hot path")
                .register(registry);
    }

    public void requestStarted() {
        inflight.incrementAndGet();
    }

    public void requestFinished() {
        inflight.updateAndGet(current -> Math.max(0, current - 1));
    }

    public int inflight() {
        return inflight.get();
    }

    /** 记录入口到响应结束的完整路由耗时。 */
    public void recordRoute(String ingressProtocol, boolean streaming, long elapsedNanos, String outcome) {
        routeTimer(ingressProtocol, streaming).record(nonNegative(elapsedNanos), TimeUnit.NANOSECONDS);
        requestCounter(ingressProtocol, streaming, outcome).increment();
    }

    /** 记录单次渠道出站请求耗时；发生 failover 时每个尝试都会独立计数。 */
    public void recordUpstream(String egressProtocol, boolean streaming, long elapsedNanos, String outcome) {
        upstreamTimer(egressProtocol, streaming).record(nonNegative(elapsedNanos), TimeUnit.NANOSECONDS);
    }

    /** 记录流式首个有效事件到达前的耗时（TTFT）。 */
    public void recordTtft(String ingressProtocol, long elapsedNanos) {
        ttftTimer(ingressProtocol).record(nonNegative(elapsedNanos), TimeUnit.NANOSECONDS);
    }

    /** 记录有界入口拒绝，reason 只能使用固定值。 */
    public void recordRejected(String reason) {
        String tag = normalizeReason(reason);
        rejectionCounters.computeIfAbsent(tag, key -> Counter.builder("prismgate.gateway.rejections")
                        .description("Gateway requests rejected before entering the hot path")
                        .tag("reason", key)
                        .register(registry))
                .increment();
    }

    private Timer routeTimer(String protocol, boolean streaming) {
        TimerKey key = new TimerKey(normalizeProtocol(protocol), streaming);
        return routeTimers.computeIfAbsent(key, value -> Timer.builder("prismgate.gateway.route.duration")
                .description("End-to-end gateway route duration")
                .tag("ingress_protocol", value.protocol())
                .tag("streaming", Boolean.toString(value.streaming()))
                .publishPercentileHistogram()
                .register(registry));
    }

    private Timer upstreamTimer(String protocol, boolean streaming) {
        TimerKey key = new TimerKey(normalizeProtocol(protocol), streaming);
        return upstreamTimers.computeIfAbsent(key, value -> Timer.builder("prismgate.gateway.upstream.duration")
                .description("Upstream attempt duration")
                .tag("egress_protocol", value.protocol())
                .tag("streaming", Boolean.toString(value.streaming()))
                .publishPercentileHistogram()
                .register(registry));
    }

    private Timer ttftTimer(String protocol) {
        TimerKey key = new TimerKey(normalizeProtocol(protocol), true);
        return ttftTimers.computeIfAbsent(key, value -> Timer.builder("prismgate.gateway.ttft")
                .description("Time to first streamed event")
                .tag("ingress_protocol", value.protocol())
                .publishPercentileHistogram()
                .register(registry));
    }

    private Counter requestCounter(String protocol, boolean streaming, String outcome) {
        CounterKey key = new CounterKey(normalizeProtocol(protocol), streaming, normalizeOutcome(outcome));
        return requestCounters.computeIfAbsent(key, value -> Counter.builder("prismgate.gateway.requests")
                .description("Gateway route completions by outcome")
                .tag("ingress_protocol", value.protocol())
                .tag("streaming", Boolean.toString(value.streaming()))
                .tag("outcome", value.outcome())
                .register(registry));
    }

    private static long nonNegative(long elapsedNanos) {
        return Math.max(0L, elapsedNanos);
    }

    private static String normalizeProtocol(String protocol) {
        if (protocol == null || protocol.isBlank()) return "unknown";
        String value = protocol.trim().toLowerCase(Locale.ROOT);
        return switch (value) {
            case "openai", "openai_chat", "openai_responses", "anthropic", "gemini" -> value;
            default -> "other";
        };
    }

    private static String normalizeOutcome(String outcome) {
        if (outcome == null || outcome.isBlank()) return "unknown";
        return switch (outcome.trim().toLowerCase(Locale.ROOT)) {
            case "success", "error", "cancel" -> outcome.trim().toLowerCase(Locale.ROOT);
            default -> "unknown";
        };
    }

    private static String normalizeReason(String reason) {
        if (reason == null || reason.isBlank()) return "unknown";
        return switch (reason.trim().toLowerCase(Locale.ROOT)) {
            case "concurrency", "queue", "rate_limit", "quota" -> reason.trim().toLowerCase(Locale.ROOT);
            default -> "other";
        };
    }

    private record TimerKey(String protocol, boolean streaming) {}

    private record CounterKey(String protocol, boolean streaming, String outcome) {}
}
