package com.banlan.llmgateway.gateway.resilience;

import com.banlan.llmgateway.core.ir.UnifiedChatResponse;
import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import java.time.Duration;

/**
 * IR 响应缓存 (Caffeine). TTL 300s, 容量 1000.
 * 缓存 UnifiedChatResponse (协议无关), 命中后 encodeClient 即返, 省上游调用 + 转换成本.
 * 仅转换链路缓存 (透传不解析故无 IR, 流式不缓存).
 */
@Slf4j
@Component
public class ResponseCache {

    private final Cache<String, UnifiedChatResponse> cache = Caffeine.newBuilder()
            .maximumSize(1000)
            .expireAfterWrite(Duration.ofSeconds(300))
            .recordStats()
            .build();

    public UnifiedChatResponse get(String key) {
        UnifiedChatResponse resp = cache.getIfPresent(key);
        if (resp != null) {
            log.debug("cache hit: {}", key.substring(0, 8));
        }
        return resp;
    }

    public void put(String key, UnifiedChatResponse resp) {
        cache.put(key, resp);
    }

    /** 缓存统计 (命中率等), 供管理后台/日志用. */
    public com.github.benmanes.caffeine.cache.stats.CacheStats stats() {
        return cache.stats();
    }
}
