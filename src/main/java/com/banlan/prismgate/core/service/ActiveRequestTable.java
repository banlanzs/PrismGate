package com.banlan.prismgate.core.service;

import com.banlan.prismgate.infra.entity.UsageLog;
import lombok.extern.slf4j.Slf4j;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Lite 模式活跃请求内存表——替代 logStart 的数据库 INSERT。
 * 仅在 {@code SPRING_PROFILES_ACTIVE=lite} 时激活。
 *
 * <p>职责：
 * <ul>
 *   <li>请求开始时暂存条目的快照（不写库），返回本地递增 ID</li>
 *   <li>请求完成时取出快照，合并完成数据后由 BatchWriter 一次 INSERT 落库</li>
 *   <li>提供当前活跃请求列表供管理台"实时请求流"展示</li>
 * </ul>
 *
 * <p>边界：上限 4096 条，超限拒绝并退化到数据库直写；驱逐的条目不会被 logComplete 更新（极小概率）。
 */
@Slf4j
@Component
@Profile("lite")
public class ActiveRequestTable {

    private static final int MAX_ACTIVE = 4096;

    private final AtomicLong counter = new AtomicLong(1);
    private final ConcurrentHashMap<Long, UsageLog> active = new ConcurrentHashMap<>();

    /** 存储请求开始时快照，返回本地 ID。超限返回 -1 表示退化。 */
    public long allocate(UsageLog entry) {
        if (active.size() >= MAX_ACTIVE) {
            log.warn("ActiveRequestTable full ({}), falling back to DB insert for logStart", active.size());
            return -1L;
        }
        long id = counter.getAndIncrement();
        entry.setId(id);
        active.put(id, entry);
        return id;
    }

    /** 取出快照并移除。返回 null 表示已被驱逐或从未入表（退化路径）。 */
    public UsageLog deallocate(long id) {
        return active.remove(id);
    }

    /** 当前活跃请求快照（只读副本，用于管理台"处理中"展示）。 */
    public List<UsageLog> snapshot() {
        return new ArrayList<>(active.values());
    }

    /** 当前活跃数量。 */
    public int size() {
        return active.size();
    }

    /** 驱逐超时未完成的条目（定时任务调用，minAge 为最短存活时间）。 */
    public int evictStale(Duration minAge) {
        long cutoff = System.nanoTime() - minAge.toNanos();
        int removed = 0;
        // UsageLog 不记录入队时间，无法精确驱逐；保留接口给未来扩展
        // 当前由僵尸日志清理兜底
        return removed;
    }
}
