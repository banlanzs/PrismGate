package com.banlan.llmgateway.gateway.resilience;

import com.banlan.llmgateway.infra.entity.Channel;
import com.banlan.llmgateway.infra.mapper.ChannelMapper;
import com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper;
import com.baomidou.mybatisplus.core.conditions.update.LambdaUpdateWrapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.time.LocalDateTime;
import java.util.List;

/**
 * 渠道健康熔断 (业务驱动 + 半开放行).
 *
 * 状态机 (channel.status):
 *   1  CLOSED     - 正常. 渠道级失败 fail_count++，达阈值(5) -> OPEN.
 *  -1  OPEN       - 熔断不选. last_check_time=下次可探测时间.
 *   2  HALF_OPEN  - 冷却到期后试探. 成功 -> CLOSED；失败 -> 再 OPEN.
 *
 * fail_count 语义：当前连续渠道级失败次数（熔断触发后保留，不清零，便于管理台展示）.
 * 仅成功时清零.
 *
 * 渠道级失败：网络/0/null、5xx、401/402/403/429.
 * 其它 4xx（如 400）视为客户端错误，不计渠道失败.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class HealthService {

    private final ChannelMapper channelMapper;

    static final int FAIL_THRESHOLD = 5;
    private static final int BASE_COOLDOWN_SECONDS = 120;
    private static final int MAX_COOLDOWN_SECONDS = 1800;

    /**
     * 是否计入渠道失败（与 ChatService failover 侧「Key/上游问题」对齐）.
     * @param httpStatus 上游状态码；null 或 0 表示连接失败/未知
     */
    public boolean isChannelLevelFailure(Integer httpStatus) {
        if (httpStatus == null || httpStatus == 0) {
            return true;
        }
        if (httpStatus >= 500) {
            return true;
        }
        return httpStatus == 401 || httpStatus == 402 || httpStatus == 403 || httpStatus == 429;
    }

    /** 业务成功: 清零连续失败并恢复 CLOSED. 异步写库，避免挡 Netty 线程. */
    public void recordSuccess(Long channelId) {
        if (channelId == null) return;
        Mono.fromRunnable(() -> doRecordSuccess(channelId))
                .subscribeOn(Schedulers.boundedElastic())
                .subscribe(null, e -> log.error("recordSuccess failed channelId={}: {}", channelId, e.toString()));
    }

    /**
     * 业务失败: 渠道级则 fail_count++，达阈值 -> OPEN（保留 fail_count 供展示）.
     */
    public void recordFailure(Long channelId, Integer httpStatus) {
        if (channelId == null) return;
        if (!isChannelLevelFailure(httpStatus)) {
            log.debug("channel {} client error ({}), not counting as channel failure", channelId, httpStatus);
            return;
        }
        final Integer status = httpStatus;
        Mono.fromRunnable(() -> doRecordFailure(channelId, status))
                .subscribeOn(Schedulers.boundedElastic())
                .subscribe(null, e -> log.error("recordFailure failed channelId={}: {}", channelId, e.toString()));
    }

    void doRecordSuccess(Long channelId) {
        int rows = channelMapper.update(null, new LambdaUpdateWrapper<Channel>()
                .eq(Channel::getId, channelId)
                .set(Channel::getFailCount, 0)
                .set(Channel::getStatus, 1)
                .set(Channel::getOpenCount, 0));
        log.debug("channel {} success, reset fail_count, rows={}", channelId, rows);
    }

    void doRecordFailure(Long channelId, Integer httpStatus) {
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
        log.info("channel {} fail_count={} httpStatus={}", channelId, failCount, httpStatus);
        // 已 OPEN 时继续累加展示，不再重复写 OPEN（避免冷却被不断刷新）
        if (ch.getStatus() != null && ch.getStatus() == -1) {
            return;
        }
        if (failCount >= FAIL_THRESHOLD) {
            int openCount = (ch.getOpenCount() == null ? 0 : ch.getOpenCount()) + 1;
            int cooldown = Math.min(BASE_COOLDOWN_SECONDS * (1 << Math.min(openCount - 1, 10)), MAX_COOLDOWN_SECONDS);
            LocalDateTime probeTime = LocalDateTime.now().plusSeconds(cooldown);
            channelMapper.update(null, new LambdaUpdateWrapper<Channel>()
                    .eq(Channel::getId, channelId)
                    .set(Channel::getStatus, -1)
                    .set(Channel::getOpenCount, openCount)
                    // 保留 fail_count，管理台「失败」列可见触发熔断的连续次数
                    .set(Channel::getLastCheckTime, probeTime));
            log.warn("channel {} circuit OPEN, fail_count={}, cooldown={}s, open_count={}",
                    channelId, failCount, cooldown, openCount);
        }
    }

    /**
     * 定时半开扫描: status=-1 且冷却到期 -> HALF_OPEN(2).
     */
    @Scheduled(fixedDelay = 30_000)
    public void halfOpenSweep() {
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
