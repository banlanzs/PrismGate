package com.banlan.prismgate.admin.controller;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.HexFormat;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 日志 API 的 single-flight + ETag 支持。
 *
 * <p>single-flight：500ms 窗口内相同参数的并发请求合并为一次 DB 查询。
 * <p>ETag：对每次查询结果计算 SHA-256 摘要，浏览器携带 {@code If-None-Match}
 * 且摘要未变时返回 304，避免传输未变化的 JSON body。
 */
@Component
public class LogQueryCache {

    /** 500ms 短缓存用于 single-flight 合并。key = 查询参数指纹。 */
    private final Cache<String, CachedResult> flightCache = Caffeine.newBuilder()
            .expireAfterWrite(Duration.ofMillis(500))
            .maximumSize(32)
            .build();

    /** ETag → 简要摘要，用于验证 If-None-Match。 */
    private final ConcurrentHashMap<String, String> etags = new ConcurrentHashMap<>();
    /** 反向：参数指纹 → 上次 ETag。 */
    private final ConcurrentHashMap<String, String> lastEtag = new ConcurrentHashMap<>();

    /**
     * 查询或合并。若已有同一 key 的飞行中结果则直接复用；否则执行 loader。
     * 返回 (body, etag, fromCache) 供 Controller 决定 HTTP 状态。
     */
    @SuppressWarnings("unchecked")
    public Mono<Map<String, Object>> coalesce(
            String key,
            String ifNoneMatch,
            Mono<Map<String, Object>> loader) {

        // 检查 single-flight 缓存
        CachedResult cached = flightCache.getIfPresent(key);
        if (cached != null) {
            return Mono.just(cached.body);
        }

        return loader.map(body -> {
            // 计算 ETag
            String etag = computeEtag(body);
            String last = lastEtag.put(key, etag);

            // 存 single-flight 缓存
            flightCache.put(key, new CachedResult(body, etag));

            // 清理旧 ETag
            if (last != null && !last.equals(etag)) {
                etags.remove(last);
            }
            etags.put(etag, key);

            return body;
        });
    }

    /** 检查 ETag 是否命中。命中返回 true（应返回 304），否则 false。 */
    public boolean etagMatch(String ifNoneMatch, String key) {
        if (ifNoneMatch == null || ifNoneMatch.isBlank()) return false;
        String latest = lastEtag.get(key);
        return latest != null && latest.equals(ifNoneMatch.trim());
    }

    /** 生成参数指纹 key。 */
    public static String buildKey(int limit, int offset, String range,
                                   Integer status, Long channelId,
                                   Integer isStreaming, String model, String logSource) {
        return String.format("%d|%d|%s|%s|%s|%s|%s|%s",
                limit, offset,
                range != null ? range : "-",
                status != null ? status : "-",
                channelId != null ? channelId : "-",
                isStreaming != null ? isStreaming : "-",
                model != null ? model : "-",
                logSource != null ? logSource : "-");
    }

    private static String computeEtag(Map<String, Object> body) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            // 只摘要不可变字段: total + log[0].id + log[-1].id
            Object total = body.get("total");
            if (total != null) md.update(total.toString().getBytes(StandardCharsets.UTF_8));
            Object logs = body.get("logs");
            if (logs instanceof java.util.List<?> list && !list.isEmpty()) {
                Object first = list.getFirst();
                Object last = list.getLast();
                if (first instanceof Map<?, ?> fm) {
                    Object id = fm.get("id");
                    if (id != null) md.update(("f:" + id).getBytes(StandardCharsets.UTF_8));
                }
                if (last instanceof Map<?, ?> lm) {
                    Object id = lm.get("id");
                    if (id != null) md.update(("l:" + id).getBytes(StandardCharsets.UTF_8));
                }
                md.update(("c:" + list.size()).getBytes(StandardCharsets.UTF_8));
            }
            return '"' + HexFormat.of().formatHex(md.digest()).substring(0, 16) + '"';
        } catch (Exception e) {
            return "\"0\"";
        }
    }

    private record CachedResult(Map<String, Object> body, String etag) {}
}
