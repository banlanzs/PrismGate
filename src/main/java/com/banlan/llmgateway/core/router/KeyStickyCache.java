package com.banlan.llmgateway.core.router;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.Optional;

/**
 * trace → keyId 的 LRU 缓存 (Caffeine). 4h TTL, 容量 1024.
 *
 * <p>key 设计为 "{channelId}:{keyId}" 形式: 不同渠道的同 traceId 互不干扰.</p>
 *
 * <p>Stats 记录命中/未命中数, 供后续管理后台或日志观察 sticky 命中率.</p>
 */
@Component
public class KeyStickyCache {

    private static final String SEP = ":";

    private final Cache<String, String> sticky = Caffeine.newBuilder()
            .maximumSize(1024)
            .expireAfterWrite(Duration.ofHours(4))
            .recordStats()
            .build();

    /**
     * 取缓存的 keyId. 返回 null = 未命中.
     * channelId 校验: 防止 trace 跨渠道串号.
     */
    public Optional<Long> get(String traceId, Long channelId) {
        if (traceId == null || traceId.isBlank() || channelId == null) return Optional.empty();
        String v = sticky.getIfPresent(traceId);
        if (v == null) return Optional.empty();
        int idx = v.indexOf(SEP);
        if (idx <= 0) return Optional.empty();
        try {
            long cachedChId = Long.parseLong(v.substring(0, idx));
            long keyId = Long.parseLong(v.substring(idx + 1));
            if (cachedChId != channelId) return Optional.empty();
            return Optional.of(keyId);
        } catch (NumberFormatException e) {
            return Optional.empty();
        }
    }

    public void put(String traceId, Long channelId, Long keyId) {
        if (traceId == null || traceId.isBlank() || channelId == null || keyId == null) return;
        sticky.put(traceId, channelId + SEP + keyId);
    }

    public com.github.benmanes.caffeine.cache.stats.CacheStats stats() {
        return sticky.stats();
    }
}