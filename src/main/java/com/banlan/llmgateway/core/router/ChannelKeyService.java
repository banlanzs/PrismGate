package com.banlan.llmgateway.core.router;

import com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper;
import com.baomidou.mybatisplus.core.conditions.update.LambdaUpdateWrapper;
import com.banlan.llmgateway.infra.entity.ChannelKey;
import com.banlan.llmgateway.infra.mapper.ChannelKeyMapper;
import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.time.Duration;
import java.time.LocalDateTime;
import java.util.Collections;
import java.util.List;
import java.util.Optional;

/**
 * ChannelKey 服务. 阶段 A 雏形: 只读 + 管理 CRUD; 熔断逻辑 (recordSuccess/recordFailure/halfOpenSweep) 留阶段 C.
 *
 * <h3>本地缓存策略</h3>
 * enabledKeysCache TTL 30s: 写操作低频 (失败/恢复/admin 改动时), 读操作高频 (每请求选 key).
 * admin 后台 addKey/removeKey 后调 {@link #invalidateCache(Long)} 立即生效.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class ChannelKeyService {

    private final ChannelKeyMapper keyMapper;

    /** 30s TTL 本地缓存, 避免每请求 SQL. */
    private final Cache<Long, List<ChannelKey>> enabledKeysCache = Caffeine.newBuilder()
            .maximumSize(500)
            .expireAfterWrite(Duration.ofSeconds(30))
            .recordStats()
            .build();

    /**
     * 列出该渠道当前可用的 key (status=1 启用 或 status=2 HALF_OPEN 试探).
     * 走 Caffeine 缓存, keyMapper 仅在缓存 miss 时调一次.
     */
    public List<ChannelKey> listEnabled(Long channelId) {
        if (channelId == null) return Collections.emptyList();
        List<ChannelKey> cached = enabledKeysCache.get(channelId,
                id -> {
                    List<ChannelKey> all = keyMapper.selectList(new LambdaQueryWrapper<ChannelKey>()
                            .eq(ChannelKey::getChannelId, id)
                            .orderByAsc(ChannelKey::getKeyIndex));
                    if (all == null) return Collections.emptyList();
                    return all.stream()
                            .filter(k -> k.getStatus() != null && (k.getStatus() == 1 || k.getStatus() == 2))
                            .toList();
                });
        return cached != null ? cached : Collections.emptyList();
    }

    /**
     * 列出该渠道所有 key (含禁用/熔断), 给 admin UI 用, 不走缓存.
     */
    public List<ChannelKey> listByChannel(Long channelId) {
        if (channelId == null) return Collections.emptyList();
        return keyMapper.selectList(new LambdaQueryWrapper<ChannelKey>()
                .eq(ChannelKey::getChannelId, channelId)
                .orderByAsc(ChannelKey::getKeyIndex));
    }

    /**
     * 取单个 key.
     */
    public Optional<ChannelKey> findById(Long keyId) {
        return Optional.ofNullable(keyMapper.selectById(keyId));
    }

    /**
     * 新增 key. 自动分配 keyIndex = max(existing)+1 (同 channel 内序号不重用).
     *
     * @return 新行 id
     */
    public Long addKey(Long channelId, String keyValue) {
        if (channelId == null || keyValue == null || keyValue.isBlank()) {
            throw new IllegalArgumentException("channelId and keyValue required");
        }
        Integer maxIdx = keyMapper.selectList(new LambdaQueryWrapper<ChannelKey>()
                        .eq(ChannelKey::getChannelId, channelId)
                        .orderByDesc(ChannelKey::getKeyIndex))
                .stream().findFirst().map(ChannelKey::getKeyIndex).orElse(-1);

        ChannelKey k = new ChannelKey();
        k.setChannelId(channelId);
        k.setKeyValue(keyValue);
        k.setKeyIndex(maxIdx + 1);
        k.setStatus(1);
        k.setFailCount(0);
        k.setOpenCount(0);
        k.setCreatedAt(LocalDateTime.now());
        k.setUpdatedAt(LocalDateTime.now());
        keyMapper.insert(k);
        invalidateCache(channelId);
        log.info("channel {} added key id={} index={}", channelId, k.getId(), k.getKeyIndex());
        return k.getId();
    }

    /** 硬删 key. */
    public void removeKey(Long keyId) {
        ChannelKey k = keyMapper.selectById(keyId);
        if (k == null) return;
        keyMapper.deleteById(keyId);
        invalidateCache(k.getChannelId());
        log.info("channel {} removed key id={}", k.getChannelId(), keyId);
    }

    /**
     * 切换启用/禁用. enabled=true -> status=1; enabled=false -> status=0.
     * 注意 0 (DISABLED) 与 -1 (OPEN) 语义不同: 0 是管理员手动关, -1 是熔断.
     */
    public void markEnabled(Long keyId, boolean enabled) {
        ChannelKey k = keyMapper.selectById(keyId);
        if (k == null) return;
        Integer targetStatus = enabled ? 1 : 0;
        keyMapper.update(null, new com.baomidou.mybatisplus.core.conditions.update.LambdaUpdateWrapper<ChannelKey>()
                .eq(ChannelKey::getId, keyId)
                .set(ChannelKey::getStatus, targetStatus)
                .set(ChannelKey::getUpdatedAt, LocalDateTime.now()));
        invalidateCache(k.getChannelId());
    }

    /** 写操作后调用, 强制下次 listEnabled 重读 DB. */
    public void invalidateCache(Long channelId) {
        if (channelId != null) enabledKeysCache.invalidate(channelId);
    }

    // ============================================================
    // 熔断 (W13) — 与 HealthService 对齐: 状态机/阈值/cooldown 公式同源
    // ============================================================

    static final int FAIL_THRESHOLD = 5;

    /** 5xx/网络: 基础冷却 120s → 指数退避, cap 1800s. */
    private static final int SERVER_BASE_COOLDOWN_SECONDS = 120;
    private static final int SERVER_MAX_COOLDOWN_SECONDS = 1800;

    /** 429 限流: 短冷却线性 30→60→90→...→300 cap. */
    private static final int RATE_LIMIT_BASE_COOLDOWN_SECONDS = 30;
    private static final int RATE_LIMIT_COOLDOWN_STEP_SECONDS = 30;
    private static final int RATE_LIMIT_MAX_COOLDOWN_SECONDS = 300;

    /** 401/403 认证: 配置/账号问题, 直接 OPEN 600s. */
    private static final int AUTH_COOLDOWN_SECONDS = 600;

    @Value("${gateway.schedule.health.auth-immediate-open:true}")
    private boolean authImmediateOpen;

    /**
     * 错误分类 (与 HealthService.categorizeError 对齐):
     * 0=未知/连接失败, 1=429限流, 2=5xx, 3=认证(401/403/402), 4=客户端4xx(不计).
     */
    public int categorizeError(Integer httpStatus) {
        if (httpStatus == null || httpStatus == 0) return 0;
        if (httpStatus == 429) return 1;
        if (httpStatus >= 500) return 2;
        if (httpStatus == 401 || httpStatus == 402 || httpStatus == 403) return 3;
        if (httpStatus >= 400) return 4;
        return 0;
    }

    public boolean isClientError(Integer httpStatus) {
        return categorizeError(httpStatus) == 4;
    }

    public boolean isKeyLevelFailure(Integer httpStatus) {
        return categorizeError(httpStatus) <= 3;
    }

    /** 业务成功: 清零连续失败并恢复 CLOSED. 异步写库. */
    public void recordSuccess(Long channelKeyId) {
        if (channelKeyId == null) return;
        Mono.fromRunnable(() -> doRecordSuccess(channelKeyId))
                .subscribeOn(Schedulers.boundedElastic())
                .subscribe(null, e -> log.error("recordSuccess failed channelKeyId={}: {}", channelKeyId, e.toString()));
    }

    /**
     * 业务失败: key 级则 fail_count++, 达阈值或认证错误 -> OPEN.
     */
    public void recordFailure(Long channelKeyId, Integer httpStatus) {
        if (channelKeyId == null) return;
        if (isClientError(httpStatus)) {
            log.debug("channelKey {} client error ({}), not counting", channelKeyId, httpStatus);
            return;
        }
        final int category = categorizeError(httpStatus);
        Mono.fromRunnable(() -> doRecordFailure(channelKeyId, category))
                .subscribeOn(Schedulers.boundedElastic())
                .subscribe(null, e -> log.error("recordFailure failed channelKeyId={}: {}", channelKeyId, e.toString()));
    }

    void doRecordSuccess(Long channelKeyId) {
        ChannelKey k = keyMapper.selectById(channelKeyId);
        if (k == null) return;
        keyMapper.update(null, new LambdaUpdateWrapper<ChannelKey>()
                .eq(ChannelKey::getId, channelKeyId)
                .set(ChannelKey::getFailCount, 0)
                .set(ChannelKey::getStatus, 1)
                .set(ChannelKey::getOpenCount, 0)
                .set(ChannelKey::getCooldownUntil, null)
                .set(ChannelKey::getCooldownDurationMs, null)
                .set(ChannelKey::getLastCheckTime, null));
        invalidateCache(k.getChannelId());
        log.debug("channelKey {} success, reset", channelKeyId);
    }

    void doRecordFailure(Long channelKeyId, int errorCategory) {
        int rows = keyMapper.update(null, new LambdaUpdateWrapper<ChannelKey>()
                .eq(ChannelKey::getId, channelKeyId)
                .setSql("fail_count = IFNULL(fail_count, 0) + 1")
                .set(ChannelKey::getLastFailureAt, LocalDateTime.now()));
        if (rows == 0) return;
        ChannelKey k = keyMapper.selectById(channelKeyId);
        if (k == null) return;
        int failCount = k.getFailCount() == null ? 0 : k.getFailCount();
        log.info("channelKey {} fail_count={} errorCategory={}", channelKeyId, failCount, errorCategory);

        if (k.getStatus() != null && k.getStatus() == -1) return;  // 已 OPEN, 不重复

        if (authImmediateOpen && errorCategory == 3) {
            openKey(k, failCount, k.getOpenCount(), AUTH_COOLDOWN_SECONDS, true);
            return;
        }
        if (failCount >= FAIL_THRESHOLD) {
            int cooldown = errorCategory == 1
                    ? rateLimitCooldown(k.getOpenCount())
                    : serverCooldown(k.getOpenCount());
            openKey(k, failCount, k.getOpenCount(), cooldown, false);
        }
    }

    private void openKey(ChannelKey k, int failCount, Integer rawOpenCount, int cooldownSeconds, boolean authTrigger) {
        int openCount = (rawOpenCount == null ? 0 : rawOpenCount) + 1;
        LocalDateTime probeTime = LocalDateTime.now().plusSeconds(cooldownSeconds);
        long cooldownUntil = System.currentTimeMillis() + cooldownSeconds * 1000L;
        keyMapper.update(null, new LambdaUpdateWrapper<ChannelKey>()
                .eq(ChannelKey::getId, k.getId())
                .set(ChannelKey::getStatus, -1)
                .set(ChannelKey::getOpenCount, openCount)
                .set(ChannelKey::getCooldownUntil, cooldownUntil)
                .set(ChannelKey::getCooldownDurationMs, cooldownSeconds * 1000L)
                .set(ChannelKey::getLastCheckTime, probeTime));
        invalidateCache(k.getChannelId());
        log.warn("channelKey {} circuit OPEN, reason={}, fail_count={}, cooldown={}s, open_count={}",
                k.getId(), authTrigger ? "AUTH_FAILURE" : "THRESHOLD",
                failCount, cooldownSeconds, openCount);
    }

    private int serverCooldown(Integer openCount) {
        int count = openCount == null ? 0 : openCount;
        return Math.min(SERVER_BASE_COOLDOWN_SECONDS * (1 << Math.min(count, 10)), SERVER_MAX_COOLDOWN_SECONDS);
    }

    private int rateLimitCooldown(Integer openCount) {
        int count = openCount == null ? 0 : openCount;
        return Math.min(RATE_LIMIT_BASE_COOLDOWN_SECONDS + count * RATE_LIMIT_COOLDOWN_STEP_SECONDS,
                RATE_LIMIT_MAX_COOLDOWN_SECONDS);
    }

    /**
     * 定时半开扫描: status=-1 且冷却到期 -> HALF_OPEN(2).
     * 与 HealthService.halfOpenSweep 同周期 (fixedDelay=30s), 但独立 @Scheduled.
     */
    @Scheduled(fixedDelay = 30_000)
    public void halfOpenSweep() {
        List<ChannelKey> open = keyMapper.selectList(new LambdaQueryWrapper<ChannelKey>()
                .eq(ChannelKey::getStatus, -1)
                .lt(ChannelKey::getLastCheckTime, LocalDateTime.now()));
        for (ChannelKey k : open) {
            keyMapper.update(null, new LambdaUpdateWrapper<ChannelKey>()
                    .eq(ChannelKey::getId, k.getId())
                    .eq(ChannelKey::getStatus, -1)
                    .set(ChannelKey::getStatus, 2));
            invalidateCache(k.getChannelId());
            log.info("channelKey {} HALF_OPEN (probing)", k.getId());
        }
    }
}