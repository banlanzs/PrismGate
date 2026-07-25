package com.banlan.prismgate.core.router;

import com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper;
import com.baomidou.mybatisplus.core.conditions.update.LambdaUpdateWrapper;
import com.banlan.prismgate.gateway.resilience.HealthService;
import com.banlan.prismgate.gateway.resilience.SettingService;
import com.banlan.prismgate.infra.entity.ChannelKey;
import com.banlan.prismgate.infra.mapper.ChannelKeyMapper;
import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.stats.CacheStats;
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
import java.util.stream.Collectors;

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
    private final SettingService settingService;

    /** 30s TTL 本地缓存, 避免每请求 SQL. 缓存 status!=0；读时再按熔断开关过滤 -1. */
    private final Cache<Long, List<ChannelKey>> enabledKeysCache = Caffeine.newBuilder()
            .maximumSize(500)
            .expireAfterWrite(Duration.ofSeconds(30))
            .recordStats()
            .build();

    /**
     * 列出该渠道当前可用的 key.
     * 熔断开: status=1 或 2；熔断关: 另含 status=-1；始终排除 status=0.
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
                            .filter(k -> k.getStatus() != null && k.getStatus() != 0)
                            .toList();
                });
        if (cached == null || cached.isEmpty()) return Collections.emptyList();
        boolean cb = isCircuitBreakerEnabled();
        return cached.stream()
                .filter(k -> {
                    int s = k.getStatus() == null ? 0 : k.getStatus();
                    if (s == 1 || s == 2) return true;
                    return !cb && s == -1;
                })
                .collect(Collectors.toList());
    }

    private boolean isCircuitBreakerEnabled() {
        return settingService == null
                || settingService.getBool(HealthService.CIRCUIT_BREAKER_ENABLED_KEY, true);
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
     * 批量获取各渠道的所有 key（含禁用/熔断），按 channelId 分组。
     * 替代逐个渠道调用 listByChannel 的 N+1 模式。
     */
    public java.util.Map<Long, List<ChannelKey>> listByChannelIds(java.util.Set<Long> channelIds) {
        if (channelIds == null || channelIds.isEmpty()) return java.util.Collections.emptyMap();
        List<ChannelKey> all = keyMapper.selectList(new LambdaQueryWrapper<ChannelKey>()
                .in(ChannelKey::getChannelId, channelIds)
                .orderByAsc(ChannelKey::getKeyIndex));
        return all.stream().collect(java.util.stream.Collectors.groupingBy(ChannelKey::getChannelId));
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

    /** 供 Actuator/Micrometer 读取，不暴露缓存内部对象。 */
    public CacheStats enabledKeysCacheStats() {
        return enabledKeysCache.stats();
    }

    public long enabledKeysCacheSize() {
        return enabledKeysCache.estimatedSize();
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

    /**
     * 使用本次路由已选出的 key 记录成功。
     * 正常 CLOSED 且无失败状态时不需要访问数据库；只有恢复状态时才异步持久化。
     */
    public void recordSuccess(ChannelKey selectedKey) {
        if (selectedKey == null || selectedKey.getId() == null) return;
        if (isHealthy(selectedKey)) return;
        persistSuccess(selectedKey.getId());
    }

    private boolean isHealthy(ChannelKey key) {
        return Integer.valueOf(1).equals(key.getStatus())
                && (key.getFailCount() == null || key.getFailCount() == 0)
                && (key.getOpenCount() == null || key.getOpenCount() == 0)
                && key.getCooldownUntil() == null
                && key.getCooldownDurationMs() == null
                && key.getLastCheckTime() == null;
    }

    /** 业务成功: 清零连续失败并恢复 CLOSED. 异步写库. */
    private void persistSuccess(Long channelKeyId) {
        if (channelKeyId == null) return;
        Mono.fromRunnable(() -> doRecordSuccess(channelKeyId))
                .subscribeOn(Schedulers.boundedElastic())
                .subscribe(null, e -> log.error("recordSuccess failed channelKeyId={}: {}", channelKeyId, e.toString()));
    }

    /**
     * 业务失败: key 级则 fail_count++, 达阈值或认证错误 -> OPEN.
     * 全局熔断关闭时跳过。
     */
    public void recordFailure(Long channelKeyId, Integer httpStatus) {
        if (channelKeyId == null) return;
        if (!isCircuitBreakerEnabled()) {
            log.debug("channelKey {} recordFailure skipped (circuit_breaker_enabled=false)", channelKeyId);
            return;
        }
        if (isClientError(httpStatus)) {
            log.debug("channelKey {} client error ({}), not counting", channelKeyId, httpStatus);
            return;
        }
        final int category = categorizeError(httpStatus);
        Mono.fromRunnable(() -> doRecordFailure(channelKeyId, category))
                .subscribeOn(Schedulers.boundedElastic())
                .subscribe(null, e -> log.error("recordFailure failed channelKeyId={}: {}", channelKeyId, e.toString()));
    }

    /**
     * 清除某渠道下全部 Key 熔断态：仅 status IN (-1, 2) → 1；不碰 status=0。
     * @return 更新行数
     */
    public int resetCircuitByChannel(Long channelId) {
        if (channelId == null) return 0;
        int rows = keyMapper.update(null, new LambdaUpdateWrapper<ChannelKey>()
                .eq(ChannelKey::getChannelId, channelId)
                .in(ChannelKey::getStatus, -1, 2)
                .set(ChannelKey::getStatus, 1)
                .set(ChannelKey::getFailCount, 0)
                .set(ChannelKey::getOpenCount, 0)
                .set(ChannelKey::getLastCheckTime, null)
                .set(ChannelKey::getCooldownUntil, null)
                .set(ChannelKey::getCooldownDurationMs, null)
                .set(ChannelKey::getLastFailureAt, null));
        invalidateCache(channelId);
        log.info("channel {} keys circuit reset, rows={}", channelId, rows);
        return rows;
    }

    /**
     * 全库清除 Key 熔断态（仅 -1/2）。
     * @return 更新行数
     */
    public int resetAllCircuits() {
        List<ChannelKey> open = keyMapper.selectList(new LambdaQueryWrapper<ChannelKey>()
                .in(ChannelKey::getStatus, -1, 2));
        int rows = keyMapper.update(null, new LambdaUpdateWrapper<ChannelKey>()
                .in(ChannelKey::getStatus, -1, 2)
                .set(ChannelKey::getStatus, 1)
                .set(ChannelKey::getFailCount, 0)
                .set(ChannelKey::getOpenCount, 0)
                .set(ChannelKey::getLastCheckTime, null)
                .set(ChannelKey::getCooldownUntil, null)
                .set(ChannelKey::getCooldownDurationMs, null)
                .set(ChannelKey::getLastFailureAt, null));
        if (open != null) {
            open.stream().map(ChannelKey::getChannelId).distinct().forEach(this::invalidateCache);
        }
        log.info("all channelKey circuits reset, rows={}", rows);
        return rows;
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
        // 失败属于低频事件。立即失效可确保下一次选出的对象带有最新 fail_count，
        // 后续成功才能进入恢复写入；正常成功路径仍保持零数据库访问。
        invalidateCache(k.getChannelId());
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
        if (!isCircuitBreakerEnabled()) return;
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
