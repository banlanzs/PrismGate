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
 * 渠道健康熔断 (参考 ccLoad: 指数退避 + 错误分类).
 *
 * 状态机 (channel.status 字段):
 *   1  CLOSED     - 正常. 业务失败 fail_count++, 达阈值(5) -> OPEN.
 *  -1  OPEN       - 熔断, ChannelService 不选. last_check_time 记录下次可探测时间.
 *   2  HALF_OPEN  - OPEN 冷却到期后定时任务转入. 放行请求试探: 成功 -> CLOSED, 失败 -> OPEN.
 *
 * 冷却策略 (指数退避, 参考 ccLoad):
 *   2min → 4min → 8min → 16min → 30min (cap).
 *   比固定 60s 更合理: 频繁失败时冷却时间递增, 避免反复试探故障渠道.
 *
 * 错误分类 (参考 ccLoad):
 *   - 渠道级 (5xx/520/524/402/429): fail_count++, 达阈值 -> OPEN
 *   - 客户端错误 (4xx 除 402/429): 不计入渠道失败 (是请求问题, 非渠道问题)
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class HealthService {

    private final ChannelMapper channelMapper;

    private static final int FAIL_THRESHOLD = 5;
    private static final int BASE_COOLDOWN_SECONDS = 120;   // 初始冷却 2min
    private static final int MAX_COOLDOWN_SECONDS = 1800;   // 最大冷却 30min

    /**
     * 业务成功: 重置所有失败计数和冷却状态.
     */
    public void recordSuccess(Long channelId) {
        channelMapper.update(null, new LambdaUpdateWrapper<Channel>()
                .eq(Channel::getId, channelId)
                .set(Channel::getFailCount, 0)
                .set(Channel::getStatus, 1)
                .set(Channel::getOpenCount, 0));
    }

    /**
     * 业务失败: fail_count++ (原子 SQL 自增防并发), 达阈值 -> OPEN(-1).
     * 冷却时间按 open_count 指数退避: 2min → 4min → 8min → 16min → 30min (cap).
     *
     * @param httpStatus 上游 HTTP 状态码, null 表示连接失败. 4xx (除 402/429) 不计入渠道失败.
     */
    public void recordFailure(Long channelId, Integer httpStatus) {
        // 错误分类: 客户端错误 (4xx 除 402/429) 不计入渠道失败
        if (httpStatus != null && httpStatus >= 400 && httpStatus < 500
                && httpStatus != 402 && httpStatus != 429) {
            log.debug("channel {} client error ({}), not counting as channel failure", channelId, httpStatus);
            return;
        }
        // 原子自增 fail_count
        channelMapper.update(null, new LambdaUpdateWrapper<Channel>()
                .eq(Channel::getId, channelId)
                .setSql("fail_count = fail_count + 1"));
        // 检查阈值
        Channel ch = channelMapper.selectById(channelId);
        if (ch != null && ch.getFailCount() != null && ch.getFailCount() >= FAIL_THRESHOLD) {
            // 计算指数退避冷却时间
            int openCount = (ch.getOpenCount() == null ? 0 : ch.getOpenCount()) + 1;
            int cooldown = Math.min(BASE_COOLDOWN_SECONDS * (1 << (openCount - 1)), MAX_COOLDOWN_SECONDS);
            LocalDateTime probeTime = LocalDateTime.now().plusSeconds(cooldown);
            channelMapper.update(null, new LambdaUpdateWrapper<Channel>()
                    .eq(Channel::getId, channelId)
                    .set(Channel::getStatus, -1)
                    .set(Channel::getOpenCount, openCount)
                    .set(Channel::getFailCount, 0)
                    .set(Channel::getLastCheckTime, probeTime));
            log.warn("channel {} circuit OPEN, cooldown={}s, open_count={}", channelId, cooldown, openCount);
        }
    }

    /**
     * 定时半开扫描: status=-1 且冷却到期 (last_check_time < now) -> 转 HALF_OPEN(2).
     * 冷却时间是指数退避的, 不是固定 60s.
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
            log.info("channel {} HALF_OPEN (probing), cooldown exhausted", ch.getId());
        }
    }
}
