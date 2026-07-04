package com.banlan.llmgateway.gateway.resilience;

import com.banlan.llmgateway.infra.entity.Channel;
import com.banlan.llmgateway.infra.mapper.ChannelMapper;
import com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper;
import com.baomidou.mybatisplus.core.conditions.update.LambdaUpdateWrapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;
import java.util.List;

/**
 * 渠道健康熔断 (业务驱动 + 半开放行, 零额外请求).
 *
 * 状态机 (channel.status 字段):
 *   1  CLOSED     - 正常. 业务失败 fail_count++, 达阈值(5) -> OPEN.
 *  -1  OPEN       - 熔断, ChannelService 不选. last_check_time 记录熔断时间.
 *   2  HALF_OPEN  - OPEN 冷却 60s 后定时任务转入. 放行请求试探: 成功 -> CLOSED, 失败 -> OPEN.
 *
 * HALF_OPEN 简化: 直接放行 (不加 probe 锁). 多请求同时试探无伤大雅
 *   (都成功则都 recordSuccess 恢复, 都失败则都回 OPEN). 避免 probe 锁泄漏卡死.
 *
 * 对比 Resilience4j: 简化版 (无滑动窗口, 用连续失败计数; 无半开探测请求, 用业务请求试探).
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class HealthService {

    private final ChannelMapper channelMapper;

    private static final int FAIL_THRESHOLD = 5;
    private static final int COOLDOWN_SECONDS = 60;

    /** 业务成功: reset fail_count=0, status=CLOSED(1). */
    public void recordSuccess(Long channelId) {
        channelMapper.update(null, new LambdaUpdateWrapper<Channel>()
                .eq(Channel::getId, channelId)
                .set(Channel::getFailCount, 0)
                .set(Channel::getStatus, 1));
    }

    /** 业务失败: fail_count++, 达阈值 -> OPEN(-1) + last_check_time. */
    public void recordFailure(Long channelId) {
        Channel ch = channelMapper.selectById(channelId);
        if (ch == null) {
            return;
        }
        int newFail = (ch.getFailCount() == null ? 0 : ch.getFailCount()) + 1;
        if (newFail >= FAIL_THRESHOLD) {
            channelMapper.update(null, new LambdaUpdateWrapper<Channel>()
                    .eq(Channel::getId, channelId)
                    .set(Channel::getFailCount, newFail)
                    .set(Channel::getStatus, -1)
                    .set(Channel::getLastCheckTime, LocalDateTime.now()));
            log.warn("channel {} circuit OPEN after {} failures", channelId, newFail);
        } else {
            channelMapper.update(null, new LambdaUpdateWrapper<Channel>()
                    .eq(Channel::getId, channelId)
                    .set(Channel::getFailCount, newFail));
        }
    }

    /** 定时半开扫描: status=-1 且冷却超 60s -> 转 HALF_OPEN(2). */
    @Scheduled(fixedDelay = 60_000)
    public void halfOpenSweep() {
        LocalDateTime threshold = LocalDateTime.now().minusSeconds(COOLDOWN_SECONDS);
        List<Channel> openChannels = channelMapper.selectList(new LambdaQueryWrapper<Channel>()
                .eq(Channel::getStatus, -1)
                .lt(Channel::getLastCheckTime, threshold));
        for (Channel ch : openChannels) {
            channelMapper.update(null, new LambdaUpdateWrapper<Channel>()
                    .eq(Channel::getId, ch.getId())
                    .eq(Channel::getStatus, -1)
                    .set(Channel::getStatus, 2));
            log.info("channel {} HALF_OPEN (probing)", ch.getId());
        }
    }
}
