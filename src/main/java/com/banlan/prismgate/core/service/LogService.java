package com.banlan.prismgate.core.service;

import com.banlan.prismgate.infra.entity.UsageLog;
import com.banlan.prismgate.infra.mapper.UsageLogMapper;
import com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.List;

/**
 * 请求日志写入 — 对标 reference/ccLoad 的"请求开始即显示"模型.
 *
 * 设计：
 *   - logStart (Full 模式): 请求开始时插入一条 status="处理中" 的记录，返回自增 id.
 *   - logStart (Lite 模式): 请求开始时不写库，存入 ActiveRequestTable，返回本地递增 id.
 *   - logComplete: 完成事件进入有界队列，按批更新/插入同一条记录并写关联 debug_log.
 *   - 队列满时走 boundedElastic 直写；所有阻塞 JDBC 调用都与 WebFlux 事件循环隔离.
 */
@Slf4j
@Service
public class LogService {

    private final UsageLogMapper usageLogMapper;
    private final UsageLogWriteBuffer usageLogWriteBuffer;

    /** Lite 模式活跃请求内存表（仅 profile=lite 时注入），Full 模式下为 null。 */
    @Autowired(required = false)
    private ActiveRequestTable activeRequestTable;

    /** Lite 模式专用批写入器：将 pending INSERT 与 UPDATE 混合提交。 */
    @Autowired(required = false)
    private UsageLogBatchWriter batchWriter;

    public LogService(UsageLogMapper usageLogMapper, UsageLogWriteBuffer usageLogWriteBuffer) {
        this.usageLogMapper = usageLogMapper;
        this.usageLogWriteBuffer = usageLogWriteBuffer;
    }

    /**
     * 请求开始时插入一条"处理中"日志，返回自增 id（用于后续 logComplete）.
     * Full  模式: DB INSERT (status=2)，返回 MySQL 自增 id.
     * Lite  模式: 内存暂存（无 DB 写入），返回本地递增 id.
     * 如果 DB/内存写入失败，返回 id=-1（不阻塞请求链路）.
     */
    public Mono<Long> logStart(UsageLog entry) {
        if (activeRequestTable != null) {
            return Mono.fromCallable(() -> {
                        if (entry.getCreatedAt() == null) {
                            entry.setCreatedAt(LocalDateTime.now(ZoneOffset.UTC));
                        }
                        if (entry.getStatus() == null) {
                            entry.setStatus(2); // 处理中
                        }
                        long tempId = activeRequestTable.allocate(entry);
                        if (tempId <= 0) {
                            // 内存表满，退化到 DB INSERT
                            usageLogMapper.insert(entry);
                            return entry.getId();
                        }
                        return tempId;
                    })
                    .subscribeOn(Schedulers.boundedElastic())
                    .doOnError(e -> log.error("logStart (lite) failed: {}", e.toString()))
                    .onErrorReturn(-1L);
        }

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

        // Lite 模式：从内存表取出原始快照，合并完成数据
        if (activeRequestTable != null && batchWriter != null) {
            UsageLog original = activeRequestTable.deallocate(entry.getId());
            if (original != null) {
                // 合并完成数据到原始快照，标记为待 INSERT
                mergeComplete(original, entry);
                original.setLitePending(true);
                return usageLogWriteBuffer.submit(original)
                        .doOnError(e -> log.error("logComplete (lite) failed for logId={}: {}", entry.getId(), e.toString()))
                        .onErrorResume(e -> Mono.empty())
                        .then();
            }
            // 内存表无快照（可能被驱逐或从退化路径进入），走普通 UPDATE 路径
        }

        return usageLogWriteBuffer.submit(entry)
                .doOnError(e -> log.error("logComplete failed for logId={}: {}", entry.getId(), e.toString()))
                .onErrorResume(e -> Mono.empty())
                .then();
    }

    /** 将完成数据合并到原始快照（跳过原始快照中已设的值，只覆盖完成字段）。 */
    private static void mergeComplete(UsageLog original, UsageLog complete) {
        original.setStatus(complete.getStatus());
        original.setStatusCode(complete.getStatusCode());
        original.setLatencyMs(complete.getLatencyMs());
        original.setFirstByteMs(complete.getFirstByteMs());
        original.setMessage(complete.getMessage());
        if (complete.getPromptTokens() != null) original.setPromptTokens(complete.getPromptTokens());
        if (complete.getCompletionTokens() != null) original.setCompletionTokens(complete.getCompletionTokens());
        if (complete.getTotalTokens() != null) original.setTotalTokens(complete.getTotalTokens());
        if (complete.getCacheReadTokens() != null) original.setCacheReadTokens(complete.getCacheReadTokens());
        if (complete.getCacheWriteTokens() != null) original.setCacheWriteTokens(complete.getCacheWriteTokens());
        if (complete.getCost() != null) original.setCost(complete.getCost());
        if (complete.getDebugLog() != null) original.setDebugLog(complete.getDebugLog());
    }

    /** 管理台查询当前"处理中"的活跃请求条目（仅 Lite 模式有数据，Full 模式返回空列表）。 */
    public List<UsageLog> activeEntries() {
        return activeRequestTable != null ? activeRequestTable.snapshot() : List.of();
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
}
