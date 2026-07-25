package com.banlan.prismgate.gateway.resilience;

import com.banlan.prismgate.core.ir.UnifiedChatRequest;
import com.banlan.prismgate.core.ir.UnifiedChatResponse;
import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import java.time.Duration;

/**
 * IR 响应缓存 (Caffeine). TTL 300s, 按权重限制总占用 (默认 32MiB).
 * 缓存 UnifiedChatResponse (协议无关), 命中后 encodeClient 即返, 省上游调用 + 转换成本.
 * 仅转换链路缓存 (透传不解析故无 IR, 流式不缓存).
 */
@Slf4j
@Component
public class ResponseCache {

    /** 测试与诊断可对照的权重上限. */
    static final long MAX_CACHE_WEIGHT = 16L * 1024 * 1024;

    private final Cache<String, UnifiedChatResponse> cache = Caffeine
            .<String, UnifiedChatResponse>newBuilder()
            .maximumWeight(MAX_CACHE_WEIGHT)
            .weigher(ResponseCache::estimateWeight)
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

    /**
     * 只缓存调用方明确要求确定性生成的纯文本请求。
     *
     * <p>缺省/非零 temperature、流式、图片和工具都可能依赖随机性或外部状态；
     * 即使缓存键不碰撞，也不能保证重复请求应返回同一响应，因此直接绕过缓存。</p>
     */
    public boolean isEligible(UnifiedChatRequest request) {
        if (request == null || request.isStream() || request.getConfig() == null
                || request.getConfig().getTemperature() == null
                || Double.compare(request.getConfig().getTemperature(), 0D) != 0) {
            return false;
        }
        if (request.getTools() != null && !request.getTools().isEmpty()) {
            return false;
        }
        String toolChoice = request.getToolChoice();
        if (toolChoice != null && !toolChoice.isBlank() && !"none".equalsIgnoreCase(toolChoice.trim())) {
            return false;
        }
        if (request.getMessages() == null) return true;
        return request.getMessages().stream()
                .filter(java.util.Objects::nonNull)
                .flatMap(message -> message.getContents() == null
                        ? java.util.stream.Stream.empty()
                        : message.getContents().stream())
                .filter(java.util.Objects::nonNull)
                .allMatch(content -> (content.getType() == null || "text".equalsIgnoreCase(content.getType()))
                        && content.getImageUrl() == null
                        && content.getToolCallId() == null
                        && content.getToolName() == null
                        && content.getToolInput() == null);
    }

    /** 触发 Caffeine 待处理淘汰 (测试用; 生产读路径不依赖). */
    void cleanUp() {
        cache.cleanUp();
    }

    /** 缓存统计 (命中率等), 供管理后台/日志用. */
    public com.github.benmanes.caffeine.cache.stats.CacheStats stats() {
        return cache.stats();
    }

    public long estimatedSize() {
        return cache.estimatedSize();
    }

    private static int estimateWeight(String key, UnifiedChatResponse response) {
        long chars = length(key) + length(response.getFinishReason());
        if (response.getMessage() != null) {
            chars += length(response.getMessage().getRole());
            if (response.getMessage().getContents() != null) {
                for (var content : response.getMessage().getContents()) {
                    chars += length(content.getType())
                            + length(content.getText())
                            + length(content.getImageUrl())
                            + length(content.getToolCallId())
                            + length(content.getToolName());
                }
            }
        }
        long bytes = 36L * 1024 + chars * 2L;
        return (int) Math.min(Integer.MAX_VALUE, Math.max(1L, bytes));
    }

    private static int length(String value) {
        return value != null ? value.length() : 0;
    }
}
