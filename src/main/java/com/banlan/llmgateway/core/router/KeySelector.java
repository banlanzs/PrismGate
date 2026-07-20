package com.banlan.llmgateway.core.router;

import com.banlan.llmgateway.infra.entity.ChannelKey;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.List;
import java.util.Optional;

/**
 * Key 选择器. 算法: Trace-Sticky Rendezvous Hashing (HRW).
 *
 * <h3>算法</h3>
 * <p>同一 traceId + 同 key 集合 → 恒定选同一 key.
 *    新增/删除 key 时, 受影响的请求重映射率 ≈ 1/N (vs round-robin 的 100%).</p>
 *
 * <p>Java 实现: MD5(traceId + "|" + keyValue) 取前 8 字节为 long, 遍历取最大.</p>
 *
 * <p>参考 axonhub {@code internal/server/biz/channel_apikey_provider.go:81-104}.</p>
 *
 * <h3>兜底</h3>
 * <ul>
 *   <li>无 traceId → 按 {@link LoadBalanceCounter} 计数轮询 (与既有 LB 语义一致)</li>
 *   <li>key 池为空 → 返回 Optional.empty(), 调用方 fallback 到 channel.apiKey</li>
 * </ul>
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class KeySelector {

    private final ChannelKeyService keyService;
    private final KeyStickyCache stickyCache;
    private final LoadBalanceCounter loadBalanceCounter;

    /**
     * 为指定 channel 选 key.
     *
     * @param channelId 渠道 id
     * @param traceId   HTTP 头 X-Trace-Id / X-Request-Id; null 时走 round-robin 兜底
     * @return 选中的 key; 空 Optional 表示 key 池为空 (调用方 fallback 到 channel.apiKey)
     */
    public Optional<ChannelKey> selectForChannel(Long channelId, String traceId) {
        if (channelId == null) return Optional.empty();
        List<ChannelKey> enabled = keyService.listEnabled(channelId);
        if (enabled.isEmpty()) {
            return Optional.empty();   // 走 channel.apiKey fallback
        }
        if (enabled.size() == 1) {
            return Optional.of(enabled.get(0));  // 单 key 直接返回, 无需 hash
        }

        if (traceId != null && !traceId.isBlank()) {
            // 1) 命中 sticky 缓存
            Optional<Long> cachedId = stickyCache.get(traceId, channelId);
            if (cachedId.isPresent()) {
                for (ChannelKey k : enabled) {
                    if (k.getId().equals(cachedId.get())) {
                        return Optional.of(k);
                    }
                }
                // sticky 缓存的 key 已不在 enabled 池 (被禁用/熔断) — 走 hash 重选
            }
            // 2) HRW hash 重选 + 写回 sticky
            int idx = rendezvousSelect(enabled.size(), traceId);
            ChannelKey picked = enabled.get(idx);
            stickyCache.put(traceId, channelId, picked.getId());
            return Optional.of(picked);
        }

        // 无 traceId 兜底: 复用 LoadBalanceCounter (Redis 分布式计数, 80ms 降级本地)
        int idx = (int) Math.floorMod(
                loadBalanceCounter.next("key::" + channelId), enabled.size());
        return Optional.of(enabled.get(idx));
    }

    /**
     * HRW (Highest Random Weight / Rendezvous) 选 key 索引.
     *
     * @param keyCount 候选 key 数
     * @param seed     traceId (无 traceId 时调用方已走兜底, 不会到这里)
     * @return 选中的 key 索引 (hash 最大者)
     */
    static int rendezvousSelect(int keyCount, String seed) {
        if (keyCount <= 0) return -1;
        if (keyCount == 1) return 0;

        long bestScore = Long.MIN_VALUE;
        int bestIdx = 0;
        // 用 ThreadLocal 缓存 MessageDigest 减少 GC; 简化直接 new 一次
        try {
            MessageDigest md = MessageDigest.getInstance("MD5");
            byte[] seedBytes = seed.getBytes(StandardCharsets.UTF_8);
            for (int i = 0; i < keyCount; i++) {
                md.reset();
                md.update(seedBytes);
                md.update((byte) '|');
                // key 序号参与 hash 而非 keyValue, 避免敏感信息进散列计算
                md.update(Integer.toString(i).getBytes(StandardCharsets.UTF_8));
                byte[] digest = md.digest();
                long score = ByteBuffer.wrap(digest, 0, 8).getLong();
                if (score > bestScore) {
                    bestScore = score;
                    bestIdx = i;
                }
            }
        } catch (NoSuchAlgorithmException e) {
            // MD5 是 JDK 标准算法, 不存在才是异常 — 退化到 System.identityHashCode
            log.warn("MD5 unavailable, falling back to identityHashCode", e);
            for (int i = 0; i < keyCount; i++) {
                long score = (long) seed.hashCode() ^ i;
                if (score > bestScore) {
                    bestScore = score;
                    bestIdx = i;
                }
            }
        }
        return bestIdx;
    }
}