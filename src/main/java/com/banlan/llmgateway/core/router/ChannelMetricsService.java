package com.banlan.llmgateway.core.router;

import org.springframework.stereotype.Service;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;

/**
 * 渠道运行时指标（进程内）：成功率、平均延迟、在途请求数。
 * 供成功率加权 / least_used / latency 策略使用；重启后归零（新渠默认成功率为 1）。
 */
@Service
public class ChannelMetricsService {

    private final ConcurrentHashMap<Long, Stats> stats = new ConcurrentHashMap<>();

    public void acquire(Long channelId) {
        if (channelId == null) return;
        stats.computeIfAbsent(channelId, id -> new Stats()).inflight.incrementAndGet();
    }

    public void release(Long channelId) {
        if (channelId == null) return;
        Stats s = stats.get(channelId);
        if (s != null) s.inflight.updateAndGet(v -> Math.max(0, v - 1));
    }

    public void recordSuccess(Long channelId, long latencyMs) {
        if (channelId == null) return;
        Stats s = stats.computeIfAbsent(channelId, id -> new Stats());
        s.success.increment();
        s.samples.increment();
        if (latencyMs > 0) {
            s.latencySum.add(latencyMs);
            s.latencyCount.increment();
        }
    }

    public void recordFailure(Long channelId, long latencyMs) {
        if (channelId == null) return;
        Stats s = stats.computeIfAbsent(channelId, id -> new Stats());
        s.failure.increment();
        s.samples.increment();
        if (latencyMs > 0) {
            s.latencySum.add(latencyMs);
            s.latencyCount.increment();
        }
    }

    /** 无样本时返回 1.0（不惩罚新渠）。 */
    public double successRate(Long channelId) {
        Stats s = channelId == null ? null : stats.get(channelId);
        if (s == null) return 1.0;
        long total = s.samples.sum();
        if (total <= 0) return 1.0;
        return Math.min(1.0, Math.max(0.0, (double) s.success.sum() / total));
    }

    public long sampleCount(Long channelId) {
        Stats s = channelId == null ? null : stats.get(channelId);
        return s == null ? 0 : s.samples.sum();
    }

    /** 无延迟样本时返回 -1。 */
    public long avgLatencyMs(Long channelId) {
        Stats s = channelId == null ? null : stats.get(channelId);
        if (s == null) return -1;
        long n = s.latencyCount.sum();
        if (n <= 0) return -1;
        return s.latencySum.sum() / n;
    }

    public int inflight(Long channelId) {
        Stats s = channelId == null ? null : stats.get(channelId);
        return s == null ? 0 : s.inflight.get();
    }

    private static final class Stats {
        final LongAdder success = new LongAdder();
        final LongAdder failure = new LongAdder();
        final LongAdder samples = new LongAdder();
        final LongAdder latencySum = new LongAdder();
        final LongAdder latencyCount = new LongAdder();
        final AtomicInteger inflight = new AtomicInteger(0);
    }
}
