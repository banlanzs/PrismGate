package com.banlan.prismgate.gateway.resilience;

import com.banlan.prismgate.infra.entity.Channel;
import com.banlan.prismgate.infra.mapper.ChannelMapper;
import com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper;
import com.baomidou.mybatisplus.core.conditions.update.LambdaUpdateWrapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.time.LocalDateTime;
import java.util.List;

/**
 * 渠道健康熔断 (业务驱动 + 半开放行 + 错误类型区分).
 *
 * <h3>状态机</h3>
 * <pre>
 *   1  CLOSED     - 正常. 渠道级失败 fail_count++，达阈值(5) -> OPEN.
 *  -1  OPEN       - 熔断不选. last_check_time=下次可探测时间.
 *   2  HALF_OPEN  - 冷却到期后试探. 成功 -> CLOSED；失败 -> 再 OPEN.
 * </pre>
 *
 * <h3>错误类型区分 (design-schedule.md §4)</h3>
 * <ul>
 *   <li>429 限流/配额 → 短冷却 30-60s（容量问题，快速恢复）；fail_count 仍递增。</li>
 *   <li>5xx / 连接失败 / 超时 → 指数退避（30s→1min→2min→...→30min cap）。</li>
 *   <li>401/403 认证失败 → 立即 OPEN（单次即可），长冷却 10min（配置问题，不宜反复尝试）。</li>
 *   <li>其他 4xx（如 400/404）→ 不计入渠道失败（客户端错误）。</li>
 * </ul>
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class HealthService {

    public static final String CIRCUIT_BREAKER_ENABLED_KEY = "circuit_breaker_enabled";

    private final ChannelMapper channelMapper;
    private final SettingService settingService;

    static final int FAIL_THRESHOLD = 5;

    /** 5xx/网络: 基础冷却 120s → 指数退避，cap 1800s。 */
    private static final int SERVER_BASE_COOLDOWN_SECONDS = 120;
    private static final int SERVER_MAX_COOLDOWN_SECONDS = 1800;

    /** 429 限流: 短冷却，线性增长（30s → 60s → 90s），cap 300s。 */
    private static final int RATE_LIMIT_BASE_COOLDOWN_SECONDS = 30;
    private static final int RATE_LIMIT_COOLDOWN_STEP_SECONDS = 30;
    private static final int RATE_LIMIT_MAX_COOLDOWN_SECONDS = 300;

    /** 401/403 认证: 信安/配置问题，直接 OPEN + 长冷却 600s。 */
    private static final int AUTH_COOLDOWN_SECONDS = 600;

    /** 是否启用 401/403 立即熔断（单次即 OPEN，不等待 fail 阈值）。 */
    @Value("${gateway.schedule.health.auth-immediate-open:true}")
    private boolean authImmediateOpen;

    // ============================================================
    // 错误分类
    // ============================================================

    /**
     * 错误分类 (与 ChannelMetricsService.errorCategory 对齐).
     * 0=未知/连接失败, 1=429限流, 2=5xx服务端, 3=认证(401/403), 4=客户端4xx(不计渠道失败).
     */
    public int categorizeError(Integer httpStatus) {
        if (httpStatus == null || httpStatus == 0) return 0;
        if (httpStatus == 429) return 1;
        if (httpStatus >= 500) return 2;
        if (httpStatus == 401 || httpStatus == 402 || httpStatus == 403) return 3;
        if (httpStatus >= 400) return 4;
        return 0;
    }

    /**
     * 是否计入渠道失败（与 ChatService failover 侧「Key/上游问题」对齐）.
     * @param httpStatus 上游状态码；null 或 0 表示连接失败/未知
     */
    public boolean isChannelLevelFailure(Integer httpStatus) {
        int cat = categorizeError(httpStatus);
        return cat <= 3; // 0(连接失败), 1(429), 2(5xx), 3(认证) 都计入
    }

    /** 是否为客户端错误（4xx 但非 401/403/429）—— 不计入渠道失败。 */
    public boolean isClientError(Integer httpStatus) {
        return categorizeError(httpStatus) == 4;
    }

    // ============================================================
    // 成功/失败记录
    // ============================================================

    /**
     * 使用本次路由已选出的渠道快照记录成功。
     * 正常 CLOSED 且无恢复字段时不访问数据库；只有恢复状态才异步持久化。
     */
    public void recordSuccess(Channel selectedChannel) {
        if (selectedChannel == null || selectedChannel.getId() == null) return;
        if (isHealthy(selectedChannel)) return;
        recordSuccess(selectedChannel.getId());
    }

    private boolean isHealthy(Channel channel) {
        return Integer.valueOf(1).equals(channel.getStatus())
                && (channel.getFailCount() == null || channel.getFailCount() == 0)
                && (channel.getOpenCount() == null || channel.getOpenCount() == 0)
                && channel.getLastCheckTime() == null;
    }

    /** 业务成功: 清零连续失败并恢复 CLOSED. 异步写库，避免挡 Netty 线程. */
    public void recordSuccess(Long channelId) {
        if (channelId == null) return;
        Mono.fromRunnable(() -> doRecordSuccess(channelId))
                .subscribeOn(Schedulers.boundedElastic())
                .subscribe(null, e -> log.error("recordSuccess failed channelId={}: {}", channelId, e.toString()));
    }

    /**
     * 业务失败: 渠道级则 fail_count++，达阈值或认证错误 -> OPEN.
     * 全局熔断关闭时跳过（双关：不写 OPEN / 不计 fail）。
     */
    public void recordFailure(Long channelId, Integer httpStatus) {
        if (channelId == null) return;
        if (!isCircuitBreakerEnabled()) {
            log.debug("channel {} recordFailure skipped (circuit_breaker_enabled=false)", channelId);
            return;
        }
        if (isClientError(httpStatus)) {
            log.debug("channel {} client error ({}), not counting as channel failure", channelId, httpStatus);
            return;
        }
        final int category = categorizeError(httpStatus);
        Mono.fromRunnable(() -> doRecordFailure(channelId, category))
                .subscribeOn(Schedulers.boundedElastic())
                .subscribe(null, e -> log.error("recordFailure failed channelId={}: {}", channelId, e.toString()));
    }

    /** 全局熔断是否开启（默认 true）。 */
    public boolean isCircuitBreakerEnabled() {
        return settingService == null || settingService.getBool(CIRCUIT_BREAKER_ENABLED_KEY, true);
    }

    /**
     * 清除单渠道熔断态：仅 status IN (-1, 2) → 1，清计数；不碰 status=0。
     * @return 更新行数
     */
    public int resetCircuit(Long channelId) {
        if (channelId == null) return 0;
        int rows = channelMapper.update(null, new LambdaUpdateWrapper<Channel>()
                .eq(Channel::getId, channelId)
                .in(Channel::getStatus, -1, 2)
                .set(Channel::getStatus, 1)
                .set(Channel::getFailCount, 0)
                .set(Channel::getOpenCount, 0)
                .set(Channel::getLastCheckTime, null));
        log.info("channel {} circuit reset, rows={}", channelId, rows);
        return rows;
    }

    /**
     * 全库清除渠道熔断态（仅 -1/2）。
     * @return 更新行数
     */
    public int resetAllCircuits() {
        int rows = channelMapper.update(null, new LambdaUpdateWrapper<Channel>()
                .in(Channel::getStatus, -1, 2)
                .set(Channel::getStatus, 1)
                .set(Channel::getFailCount, 0)
                .set(Channel::getOpenCount, 0)
                .set(Channel::getLastCheckTime, null));
        log.info("all channel circuits reset, rows={}", rows);
        return rows;
    }

    // ============================================================
    // 内部实现
    // ============================================================

    void doRecordSuccess(Long channelId) {
        int rows = channelMapper.update(null, new LambdaUpdateWrapper<Channel>()
                .eq(Channel::getId, channelId)
                .set(Channel::getFailCount, 0)
                .set(Channel::getStatus, 1)
                .set(Channel::getOpenCount, 0)
                .set(Channel::getLastCheckTime, null));
        log.debug("channel {} success, reset fail_count, rows={}", channelId, rows);
    }

    void doRecordFailure(Long channelId, int errorCategory) {
        int rows = channelMapper.update(null, new LambdaUpdateWrapper<Channel>()
                .eq(Channel::getId, channelId)
                .setSql("fail_count = IFNULL(fail_count, 0) + 1"));
        if (rows == 0) {
            log.warn("channel {} recordFailure: no row updated (id missing?)", channelId);
            return;
        }
        Channel ch = channelMapper.selectById(channelId);
        if (ch == null) {
            log.warn("channel {} recordFailure: select after incr returned null", channelId);
            return;
        }
        int failCount = ch.getFailCount() == null ? 0 : ch.getFailCount();
        log.info("channel {} fail_count={} errorCategory={} (0=conn,1=429,2=5xx,3=auth)",
                channelId, failCount, errorCategory);

        // 已 OPEN 时继续累加展示，不再重复写 OPEN（避免冷却被不断刷新）
        if (ch.getStatus() != null && ch.getStatus() == -1) {
            return;
        }

        // 401/403 认证错误：立即 OPEN（单次即触发，不等阈值）
        if (authImmediateOpen && errorCategory == 3) {
            openCircuit(channelId, failCount, ch.getOpenCount(), AUTH_COOLDOWN_SECONDS, true);
            return;
        }

        // 429 限流：短冷却，但阈值同正常（仍需要连续 5 次）
        // 5xx/网络：指数退避
        if (failCount >= FAIL_THRESHOLD) {
            int cooldown = errorCategory == 1
                    ? rateLimitCooldown(ch.getOpenCount())
                    : serverCooldown(ch.getOpenCount());
            openCircuit(channelId, failCount, ch.getOpenCount(), cooldown, false);
        }
    }

    private void openCircuit(Long channelId, int failCount, Integer rawOpenCount, int cooldownSeconds, boolean authTrigger) {
        int openCount = (rawOpenCount == null ? 0 : rawOpenCount) + 1;
        LocalDateTime probeTime = LocalDateTime.now().plusSeconds(cooldownSeconds);
        channelMapper.update(null, new LambdaUpdateWrapper<Channel>()
                .eq(Channel::getId, channelId)
                .set(Channel::getStatus, -1)
                .set(Channel::getOpenCount, openCount)
                .set(Channel::getLastCheckTime, probeTime));
        String reason = authTrigger ? "AUTH_FAILURE" : "THRESHOLD";
        log.warn("channel {} circuit OPEN, reason={}, fail_count={}, cooldown={}s, open_count={}, errorCategory={}",
                channelId, reason, failCount, cooldownSeconds, openCount, authTrigger ? 3 : "non-auth");
    }

    /** 5xx/网络: 指数退避 120→240→480→960→1800 cap。 */
    private int serverCooldown(Integer openCount) {
        int count = openCount == null ? 0 : openCount;
        return Math.min(SERVER_BASE_COOLDOWN_SECONDS * (1 << Math.min(count, 10)), SERVER_MAX_COOLDOWN_SECONDS);
    }

    /** 429: 线性增长 30→60→90→...→300 cap。 */
    private int rateLimitCooldown(Integer openCount) {
        int count = openCount == null ? 0 : openCount;
        return Math.min(RATE_LIMIT_BASE_COOLDOWN_SECONDS + count * RATE_LIMIT_COOLDOWN_STEP_SECONDS,
                RATE_LIMIT_MAX_COOLDOWN_SECONDS);
    }

    // ============================================================
    // 定时半开扫描
    // ============================================================

    /**
     * 定时半开扫描: status=-1 且冷却到期 -> HALF_OPEN(2).
     */
    @Scheduled(fixedDelay = 30_000)
    public void halfOpenSweep() {
        if (!isCircuitBreakerEnabled()) return;
        List<Channel> openChannels = channelMapper.selectList(new LambdaQueryWrapper<Channel>()
                .eq(Channel::getStatus, -1)
                .lt(Channel::getLastCheckTime, LocalDateTime.now()));
        for (Channel ch : openChannels) {
            channelMapper.update(null, new LambdaUpdateWrapper<Channel>()
                    .eq(Channel::getId, ch.getId())
                    .eq(Channel::getStatus, -1)
                    .set(Channel::getStatus, 2));
            log.info("channel {} HALF_OPEN (probing), cooldown exhausted, fail_count={}",
                    ch.getId(), ch.getFailCount());
        }
    }
}
