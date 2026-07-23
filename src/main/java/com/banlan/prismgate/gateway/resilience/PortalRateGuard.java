package com.banlan.prismgate.gateway.resilience;

import org.springframework.stereotype.Component;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 公开门户 IP 级滑动窗口限流，防 Key 枚举与刷接口。
 * 纯内存实现：单机部署足够；不依赖 Redis，避免门户在 Redis 抖动时被连带阻断。
 */
@Component
public class PortalRateGuard {

    private static final int MAX_REQUESTS = 20;
    private static final long WINDOW_MS = 60_000L;
    private static final int MAX_TRACKED_IPS = 5_000;

    private final Map<String, Deque<Long>> hits = new ConcurrentHashMap<>();

    /** @return true 允许；false 超限 */
    public boolean allow(String clientIp) {
        String ip = (clientIp == null || clientIp.isBlank()) ? "unknown" : clientIp.trim();
        long now = System.currentTimeMillis();
        if (hits.size() > MAX_TRACKED_IPS) {
            // 粗暴回收：超过容量时清理空窗口，避免无界增长
            hits.entrySet().removeIf(e -> {
                Deque<Long> q = e.getValue();
                synchronized (q) {
                    prune(q, now);
                    return q.isEmpty();
                }
            });
        }
        Deque<Long> queue = hits.computeIfAbsent(ip, k -> new ArrayDeque<>());
        synchronized (queue) {
            prune(queue, now);
            if (queue.size() >= MAX_REQUESTS) {
                return false;
            }
            queue.addLast(now);
            return true;
        }
    }

    private static void prune(Deque<Long> queue, long now) {
        long cutoff = now - WINDOW_MS;
        while (!queue.isEmpty() && queue.peekFirst() < cutoff) {
            queue.removeFirst();
        }
    }
}
