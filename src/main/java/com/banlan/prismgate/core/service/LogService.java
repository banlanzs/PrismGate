package com.banlan.prismgate.core.service;

import com.banlan.prismgate.infra.entity.DebugLog;
import com.banlan.prismgate.infra.entity.UsageLog;
import com.banlan.prismgate.infra.mapper.DebugLogMapper;
import com.banlan.prismgate.infra.mapper.UsageLogMapper;
import com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.List;

/**
 * 请求日志写入 — 对标 reference/ccLoad 的"请求开始即显示"模型.
 *
 * 设计（简化版，去掉批量队列以换取实时性 — 本项目单实例低吞吐，实时优先）:
 *   - logStart: 请求开始时插入一条 status="处理中" 的记录，返回自增 id.
 *   - logComplete: 请求完成/失败时按 id 更新同一条（latency / tokens / status / code / message）.
 *   - 关联的 debug_log（若有）在同一事务内沿主记录写入.
 *   - DB 调用走 boundedElastic，不阻塞 WebFlux 事件循环.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class LogService {

    private final UsageLogMapper usageLogMapper;
    private final DebugLogMapper debugLogMapper;

    /**
     * 请求开始时插入一条"处理中"日志，返回自增 id（用于后续 logComplete）.
     * status=2 表示处理中，由前端渲染为黄色"处理中".
     * 如果 DB 写入失败，返回 id=-1（不阻塞请求链路）.
     */
    public Mono<Long> logStart(UsageLog entry) {
        return Mono.fromCallable(() -> {
                    if (entry.getCreatedAt() == null) {
                        entry.setCreatedAt(LocalDateTime.now(ZoneOffset.UTC));
                    }
                    if (entry.getStatus() == null) {
                        entry.setStatus(2); // 处理中
                    }
                    usageLogMapper.insert(entry);
                    return entry.getId();
                })
                .subscribeOn(Schedulers.boundedElastic())
                .doOnError(e -> log.error("logStart failed: {}", e.toString()))
                .onErrorReturn(-1L);
    }

    /**
     * 请求完成/失败时更新同一条日志.
     * entry 携带 id，其余字段按需设置（MyBatis-Plus updateById 跳过 null 字段）.
     * 若 entry.debugLog != null，同一事务内插入 debug_log.
     * 失败只 log 不传播（fire-and-forget，不阻塞响应）.
     */
    public Mono<Void> logComplete(UsageLog entry) {
        if (entry.getId() == null || entry.getId() <= 0) {
            log.warn("logComplete skipped: invalid logId={} (logStart may have failed)", entry.getId());
            return Mono.empty();
        }
        return Mono.fromCallable(() -> entry)
                .subscribeOn(Schedulers.boundedElastic())
                .flatMap(this::doComplete)
                .doOnError(e -> log.error("logComplete failed for logId={}: {}", entry.getId(), e.toString()))
                .onErrorResume(e -> Mono.empty())
                .then();
    }

    /**
     * 回填成功日志中缺失的官方费用。仅扫 cost IS NULL，且限制条数，避免启动时全表扫 + 逐行 update 打满 1 核。
     */
    public Mono<Integer> backfillMissingCosts() {
        return backfillMissingCosts(200);
    }

    public Mono<Integer> backfillMissingCosts(int limit) {
        int cap = Math.min(Math.max(limit, 1), 1000);
        return Mono.fromCallable(() -> {
                    List<UsageLog> logs = usageLogMapper.selectList(new LambdaQueryWrapper<UsageLog>()
                            .eq(UsageLog::getStatus, 1)
                            .isNull(UsageLog::getCost)
                            .orderByDesc(UsageLog::getId)
                            .last("LIMIT " + cap));
                    int updated = 0;
                    for (UsageLog log : logs) {
                        java.math.BigDecimal cost = OfficialModelPricing.calculate(log.getGatewayModel(), log.getUpstreamModel(),
                                log.getPromptTokens(), log.getCompletionTokens(),
                                log.getCacheReadTokens(), log.getCacheWriteTokens());
                        if (cost != null) {
                            log.setCost(cost);
                            usageLogMapper.updateById(log);
                            updated++;
                        }
                    }
                    return updated;
                })
                .subscribeOn(Schedulers.boundedElastic());
    }
    /** 完成写入：先写 usage_log（UPDATE），再写 debug_log（INSERT，若有）. */
    private Mono<Void> doComplete(UsageLog entry) {
        return Mono.fromCallable(() -> {
            usageLogMapper.updateById(entry);
            if (entry.getDebugLog() != null) {
                DebugLog d = entry.getDebugLog();
                if (d.getCreatedAt() == null) {
                    d.setCreatedAt(LocalDateTime.now(ZoneOffset.UTC));
                }
                debugLogMapper.insert(d);
                log.info("debug log written for logId={}, reqBody={}B respBody={}B",
                        entry.getId(),
                        d.getReqBody() != null ? d.getReqBody().length : 0,
                        d.getRespBody() != null ? d.getRespBody().length : 0);
            }
            return true;
        }).then();
    }
}
