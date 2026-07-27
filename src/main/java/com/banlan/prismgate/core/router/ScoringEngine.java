package com.banlan.prismgate.core.router;

import com.banlan.prismgate.admin.dto.SelectedChannel;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.util.Comparator;
import java.util.List;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 渠道统一评分引擎 (design-schedule.md §3 + §7).
 *
 * <h3>评分公式</h3>
 * 每个候选渠道的综合得分由以下因子加权求和：
 * <pre>
 *   score = w_success * successScore     (成功率, [0,1])
 *         + w_latency * latencyScore     (延迟得分, [0,1], 越低越好)
 *         + w_inflight * inflightScore   (并发利用率得分, [0,1])
 *         + explorationBonus             (探索加分, 0 或配置值)
 * </pre>
 *
 * <h3>请求类型感知</h3>
 * 流式请求用 TTFT 替代总延迟计算 latencyScore（TTFT 对流式体验最关键），
 * 非流式请求用总延迟。
 *
 * <h3>探索机制</h3>
 * 每 N 个请求（默认 20），给样本量最少的健康渠道一次探索加分，
 * 避免流量永久集中到单个渠道，同时给恢复后的渠道重新被发现的机会。
 */
@Slf4j
@Component
public class ScoringEngine {

    private final ChannelMetricsService metrics;
    private final HealthAwareSupport health;

    /** 成功率权重。 */
    private final double wSuccess;
    /** 延迟/TTFT 权重。 */
    private final double wLatency;
    /** 并发利用率权重。 */
    private final double wInflight;
    /** 成功率最低阈值（低于此值大幅降分，而非仅线性打折）。 */
    private final double successThreshold;
    /** 探索间隔（每 N 个请求触发一次探索）。 */
    private final int explorationInterval;
    /** 探索加分值（加到被选中的低流量渠道得分上）。 */
    private final double explorationBonus;

    private final AtomicLong requestCounter = new AtomicLong(0);

    public ScoringEngine(ChannelMetricsService metrics,
                         HealthAwareSupport health,
                         @Value("${gateway.schedule.scoring.success-weight:0.5}") double wSuccess,
                         @Value("${gateway.schedule.scoring.latency-weight:0.3}") double wLatency,
                         @Value("${gateway.schedule.scoring.inflight-weight:0.2}") double wInflight,
                         @Value("${gateway.schedule.scoring.success-threshold:0.5}") double successThreshold,
                         @Value("${gateway.schedule.scoring.exploration-interval:20}") int explorationInterval,
                         @Value("${gateway.schedule.scoring.exploration-bonus:0.15}") double explorationBonus) {
        this.metrics = metrics;
        this.health = health;
        this.wSuccess = wSuccess;
        this.wLatency = wLatency;
        this.wInflight = wInflight;
        this.successThreshold = Math.max(0.0, Math.min(1.0, successThreshold));
        this.explorationInterval = Math.max(1, explorationInterval);
        this.explorationBonus = Math.max(0.0, explorationBonus);
    }

    /** 单测用：默认参数。 */
    public ScoringEngine() {
        this(new ChannelMetricsService(), new HealthAwareSupport(new ChannelMetricsService(), true, 10, 20),
                0.5, 0.3, 0.2, 0.5, 20, 0.15);
    }

    // ============================================================
    // 公共 API
    // ============================================================

    /**
     * 对候选渠道按综合得分降序排列。
     * @param candidates 候选渠道列表
     * @param streaming  true=流式请求（用 TTFT 评分），false=非流式（用总延迟评分）
     * @return 按得分降序排列的新列表（首选在 index 0）
     */
    public List<SelectedChannel> rank(List<SelectedChannel> candidates, boolean streaming) {
        if (candidates == null || candidates.isEmpty()) return List.of();
        if (candidates.size() == 1) return candidates;

        // 确定是否触发探索
        boolean explore = shouldExplore();
        Long exploreTarget = explore ? pickExplorationTarget(candidates) : null;
        if (explore && exploreTarget != null) {
            log.debug("exploration round: boosting channel {}", exploreTarget);
        }

        final boolean useTtft = streaming;
        return candidates.stream()
                .sorted(Comparator.<SelectedChannel, Double>comparing(c ->
                        score(c, useTtft, exploreTarget) + jitter()).reversed())
                .toList();
    }

    /**
     * 计算单个渠道的综合得分 [0, 1]。
     */
    public double score(SelectedChannel c, boolean streaming) {
        return score(c, streaming, null);
    }

    // ============================================================
    // 内部评分逻辑
    // ============================================================

    private double score(SelectedChannel c, boolean useTtft, Long exploreTargetId) {
        if (c == null || c.channel() == null) return 0.0;
        Long id = c.channel().getId();

        // 1. 成功率得分
        double successRate = metrics.ewmaSuccessRate(id);
        double successScore;
        if (successRate < successThreshold) {
            // 低于阈值：大幅降分（二次惩罚），但保留恢复可能
            successScore = successRate * successRate / successThreshold;
        } else {
            successScore = successRate;
        }

        // 2. 延迟得分：用 EWMA 值，越低越好
        long latencyMs = useTtft ? metrics.ewmaTtftMs(id) : metrics.ewmaLatencyMs(id);
        // TTFT 无样本时回退到总延迟
        if (useTtft && latencyMs < 0) {
            latencyMs = metrics.ewmaLatencyMs(id);
        }
        double latencyScore = latencyToScore(latencyMs);

        // 3. 并发利用率得分：inflight 越低越好
        int inflight = metrics.inflight(id);
        double inflightScore = inflightToScore(inflight);

        // 4. 基础得分（加权和）
        double score = wSuccess * successScore + wLatency * latencyScore + wInflight * inflightScore;

        // 5. 探索加分
        if (exploreTargetId != null && exploreTargetId.equals(id)) {
            score += explorationBonus;
        }

        return Math.min(1.0, Math.max(0.0, score));
    }

    /** 延迟 ms → [0,1] 得分（1=最快）。无样本返回 0.5（中性，不惩罚也不奖励）。 */
    static double latencyToScore(long latencyMs) {
        if (latencyMs <= 0) return 0.5;
        // 对数归一化：假设 50ms=极快(≈1.0), 5000ms=极慢(≈0.1), 500ms=中等(≈0.5)
        if (latencyMs <= 50) return 1.0;
        if (latencyMs >= 10_000) return 0.05;
        double logLatency = Math.log((double) latencyMs);
        double score = 1.0 - (logLatency - Math.log(50)) / (Math.log(10_000) - Math.log(50));
        return Math.max(0.05, Math.min(1.0, score));
    }

    /** inflight → [0,1] 得分（1=空闲）。 */
    static double inflightToScore(int inflight) {
        if (inflight <= 0) return 1.0;
        if (inflight >= 20) return 0.05;
        // 线性下降：0→1.0, 5→0.75, 10→0.5, 15→0.25
        return Math.max(0.05, 1.0 - (double) inflight / 20.0);
    }

    // ============================================================
    // 探索机制
    // ============================================================

    /** 微量随机扰动（±0.04），打散同分渠道的固定顺序，避免流量永远集中到 DB 返回的第一条。 */
    private static double jitter() {
        return (ThreadLocalRandom.current().nextDouble() - 0.5) * 0.08;
    }

    /** 每 N 个请求触发一次探索。 */
    private boolean shouldExplore() {
        long count = requestCounter.incrementAndGet();
        if (count < 0) { // overflow 重置
            requestCounter.set(0);
            count = 0;
        }
        return count % explorationInterval == 0;
    }

    /**
     * 从候选渠道中选一个探索目标：
     * 优先选成功率正常、样本量最少的渠道（让"冷"渠道有机会证明自己）。
     */
    private Long pickExplorationTarget(List<SelectedChannel> candidates) {
        if (candidates.isEmpty()) return null;
        // 过滤：成功率 >= threshold 的健康渠道
        List<SelectedChannel> healthy = candidates.stream()
                .filter(c -> metrics.ewmaSuccessRate(c.channel().getId()) >= successThreshold)
                .toList();
        if (healthy.isEmpty()) {
            // 全部不健康时随机选一个（给恢复中的渠道机会）
            return candidates.get(ThreadLocalRandom.current().nextInt(candidates.size())).channel().getId();
        }
        // 选样本量最少的（最需要探索的）
        return healthy.stream()
                .min(Comparator.comparingLong(c -> metrics.sampleCount(c.channel().getId())))
                .map(c -> c.channel().getId())
                .orElse(null);
    }
}
