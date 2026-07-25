package com.banlan.prismgate.core.router;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;

/**
 * 渠道运行时指标（进程内）：EWMA 延迟/成功率/TTFT、在途请求数、错误类型分类。
 * <p>
 * 供 ScoringEngine + 负载均衡策略使用；重启后归零（新渠默认成功率为 1）。
 * <p>
 * 按 channel 维度隔离统计，不同 key、上游模型、协议的表现可能不同——
 * 当前实现以 channelId 为粒度（与熔断、数据库维度对齐），
 * 后续可扩展为 (channelId, upstreamModel, protocol) 复合键。
 */
@Service
public class ChannelMetricsService {

    /** EWMA 平滑因子：延迟 (α=0.2)，近期样本权重较高。 */
    private final double latencyAlpha;
    /** EWMA 平滑因子：TTFT (α=0.3)，首 token 延迟变化快，需要更快响应。 */
    private final double ttftAlpha;
    /** EWMA 平滑因子：成功率 (α=0.1)，成功率应更平滑，避免单个异常抖动。 */
    private final double successAlpha;

    private final ConcurrentHashMap<Long, Stats> stats = new ConcurrentHashMap<>();

    public ChannelMetricsService(
            @Value("${gateway.schedule.metrics.latency-alpha:0.2}") double latencyAlpha,
            @Value("${gateway.schedule.metrics.ttft-alpha:0.3}") double ttftAlpha,
            @Value("${gateway.schedule.metrics.success-alpha:0.1}") double successAlpha) {
        this.latencyAlpha = clamp(latencyAlpha, 0.01, 0.99);
        this.ttftAlpha = clamp(ttftAlpha, 0.01, 0.99);
        this.successAlpha = clamp(successAlpha, 0.01, 0.99);
    }

    /** 单测用：默认参数。 */
    public ChannelMetricsService() {
        this(0.2, 0.3, 0.1);
    }

    // ============================================================
    // inflight 管理
    // ============================================================

    public void acquire(Long channelId) {
        if (channelId == null) return;
        stats.computeIfAbsent(channelId, id -> new Stats()).inflight.incrementAndGet();
    }

    public void release(Long channelId) {
        if (channelId == null) return;
        Stats s = stats.get(channelId);
        if (s != null) s.inflight.updateAndGet(v -> Math.max(0, v - 1));
    }

    // ============================================================
    // 成功/失败 记录（兼容旧 API + 扩展字段）
    // ============================================================

    /** 记录成功 — 总延迟。 */
    public void recordSuccess(Long channelId, long latencyMs) {
        record(channelId, true, latencyMs, -1, 0);
    }

    /** 记录成功 — 总延迟 + 首 token 延迟（流式用）。 */
    public void recordSuccess(Long channelId, long latencyMs, long ttftMs) {
        record(channelId, true, latencyMs, ttftMs, 0);
    }

    /** 记录失败 — 总延迟。 */
    public void recordFailure(Long channelId, long latencyMs) {
        record(channelId, false, latencyMs, -1, 0);
    }

    /**
     * 记录失败 — 总延迟 + 错误分类。
     * @param errorCategory 0=未知/连接失败, 1=429限流, 2=5xx服务端, 3=认证(401/403), 4=客户端4xx
     */
    public void recordFailure(Long channelId, long latencyMs, int errorCategory) {
        record(channelId, false, latencyMs, -1, errorCategory);
    }

    private void record(Long channelId, boolean success, long latencyMs, long ttftMs, int errorCategory) {
        if (channelId == null) return;
        Stats s = stats.computeIfAbsent(channelId, id -> new Stats());
        if (success) {
            s.successCount.increment();
        } else {
            s.failureCount.increment();
            switch (errorCategory) {
                case 1 -> s.rateLimit429.increment();
                case 2 -> s.server5xx.increment();
                case 3 -> s.authError.increment();
                default -> s.otherError.increment();
            }
        }
        s.totalSamples.increment();

        // EWMA 延迟更新 (仅当有有效延迟时)
        if (latencyMs > 0) {
            s.ewmaLatency.updateAndGet(current ->
                    current < 0 ? latencyMs : (long) (latencyAlpha * latencyMs + (1 - latencyAlpha) * current));
        }

        // EWMA TTFT 更新 (仅流式路径传入有效值)
        if (ttftMs > 0) {
            s.ewmaTtft.updateAndGet(current ->
                    current < 0 ? ttftMs : (long) (ttftAlpha * ttftMs + (1 - ttftAlpha) * current));
        }

        // EWMA 成功率更新: rate = α * (1|0) + (1-α) * rate
        if (!s.ewmaInitialized.get()) {
            // 首个样本直接设为目标值，不做平滑
            s.ewmaSuccessRate.set(Double.doubleToRawLongBits(success ? 1.0 : 0.0));
            s.ewmaInitialized.set(true);
        } else {
            s.ewmaSuccessRate.updateAndGet(current -> {
                double sample = success ? 1.0 : 0.0;
                double prev = Double.longBitsToDouble(current);
                double next = successAlpha * sample + (1 - successAlpha) * prev;
                return Double.doubleToRawLongBits(next);
            });
        }
    }

    // ============================================================
    // 查询接口
    // ============================================================

    /** 无样本时返回 1.0（不惩罚新渠）。 */
    public double ewmaSuccessRate(Long channelId) {
        Stats s = channelId == null ? null : stats.get(channelId);
        if (s == null || !s.ewmaInitialized.get()) return 1.0;
        return Double.longBitsToDouble(s.ewmaSuccessRate.get());
    }

    /** EWMA 平均延迟 (ms)，无样本返回 -1。 */
    public long ewmaLatencyMs(Long channelId) {
        Stats s = channelId == null ? null : stats.get(channelId);
        return s == null ? -1 : s.ewmaLatency.get();
    }

    /** EWMA TTFT (ms)，无样本返回 -1。 */
    public long ewmaTtftMs(Long channelId) {
        Stats s = channelId == null ? null : stats.get(channelId);
        return s == null ? -1 : s.ewmaTtft.get();
    }

    /** 总样本数。 */
    public long sampleCount(Long channelId) {
        Stats s = channelId == null ? null : stats.get(channelId);
        return s == null ? 0 : s.totalSamples.sum();
    }

    /** 当前在途请求数。 */
    public int inflight(Long channelId) {
        Stats s = channelId == null ? null : stats.get(channelId);
        return s == null ? 0 : s.inflight.get();
    }

    /** 全局在途请求数，供运行指标使用。 */
    public int totalInflight() {
        return stats.values().stream().mapToInt(s -> s.inflight.get()).sum();
    }

    /** 全局样本数，供运行指标使用。 */
    public long totalSamples() {
        return stats.values().stream().mapToLong(s -> s.totalSamples.sum()).sum();
    }

    /** 有样本渠道的平均 EWMA 总延迟；无样本返回 -1。 */
    public double averageEwmaLatencyMs() {
        return average(value -> value.ewmaLatency.get());
    }

    /** 有流式样本渠道的平均 EWMA TTFT；无样本返回 -1。 */
    public double averageEwmaTtftMs() {
        return average(value -> value.ewmaTtft.get());
    }

    private double average(java.util.function.ToLongFunction<Stats> value) {
        long total = 0;
        int count = 0;
        for (Stats stat : stats.values()) {
            long current = value.applyAsLong(stat);
            if (current >= 0) {
                total += current;
                count++;
            }
        }
        return count == 0 ? -1 : (double) total / count;
    }

    /** 429 限流次数。 */
    public long rateLimit429Count(Long channelId) {
        Stats s = channelId == null ? null : stats.get(channelId);
        return s == null ? 0 : s.rateLimit429.sum();
    }

    /** 5xx 服务端错误次数。 */
    public long server5xxCount(Long channelId) {
        Stats s = channelId == null ? null : stats.get(channelId);
        return s == null ? 0 : s.server5xx.sum();
    }

    /** 认证失败次数 (401/403)。 */
    public long authErrorCount(Long channelId) {
        Stats s = channelId == null ? null : stats.get(channelId);
        return s == null ? 0 : s.authError.sum();
    }

    // ============================================================
    // 兼容旧 API（供 HealthAwareSupport/LatencyPreferStrategy 等当前使用者）
    // ============================================================

    /** @deprecated 使用 {@link #ewmaSuccessRate(Long)} */
    @Deprecated
    public double successRate(Long channelId) {
        return ewmaSuccessRate(channelId);
    }

    /** @deprecated 使用 {@link #ewmaLatencyMs(Long)} */
    @Deprecated
    public long avgLatencyMs(Long channelId) {
        return ewmaLatencyMs(channelId);
    }

    // ============================================================
    // 内部结构
    // ============================================================

    private static final class Stats {
        /** EWMA 成功率 (Double.doubleToRawLongBits 存储)。 */
        final AtomicLong ewmaSuccessRate = new AtomicLong(0);
        final java.util.concurrent.atomic.AtomicBoolean ewmaInitialized = new java.util.concurrent.atomic.AtomicBoolean(false);
        /** EWMA 总延迟 (ms)。-1=无样本。 */
        final AtomicLong ewmaLatency = new AtomicLong(-1);
        /** EWMA TTFT (ms)。-1=无样本。 */
        final AtomicLong ewmaTtft = new AtomicLong(-1);

        final AtomicInteger inflight = new AtomicInteger(0);
        final LongAdder successCount = new LongAdder();
        final LongAdder failureCount = new LongAdder();
        final LongAdder totalSamples = new LongAdder();

        /** 错误分类计数。 */
        final LongAdder rateLimit429 = new LongAdder();
        final LongAdder server5xx = new LongAdder();
        final LongAdder authError = new LongAdder();
        final LongAdder otherError = new LongAdder();
    }

    private static double clamp(double value, double min, double max) {
        return Math.max(min, Math.min(max, value));
    }
}
