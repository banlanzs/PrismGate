package com.banlan.prismgate.core.service;

import com.banlan.prismgate.infra.entity.DebugLog;
import com.banlan.prismgate.infra.entity.UsageLog;
import com.banlan.prismgate.infra.mapper.DebugLogMapper;
import com.banlan.prismgate.infra.mapper.UsageLogMapper;
import org.apache.ibatis.session.ExecutorType;
import org.apache.ibatis.session.SqlSession;
import org.apache.ibatis.session.SqlSessionFactory;
import org.springframework.stereotype.Component;

import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.List;

/**
 * 在单个 MyBatis BATCH 会话和事务中提交完成日志，减少连接获取、提交和 JDBC 往返开销。
 */
@Component
public class UsageLogBatchWriter {

    private final SqlSessionFactory sessionFactory;

    public UsageLogBatchWriter(SqlSessionFactory sessionFactory) {
        this.sessionFactory = sessionFactory;
    }

    /** 队列刷新和溢出直写共用一个写者，避免同一日志的 Debug Upsert 交错执行。 */
    public synchronized void writeBatch(List<UsageLog> entries) {
        if (entries == null || entries.isEmpty()) return;

        try (SqlSession session = sessionFactory.openSession(ExecutorType.BATCH, false)) {
            try {
                UsageLogMapper usageLogMapper = session.getMapper(UsageLogMapper.class);
                DebugLogMapper debugLogMapper = session.getMapper(DebugLogMapper.class);
                for (UsageLog entry : entries) {
                    if (entry.isLitePending()) {
                        // Lite 模式首次入库：INSERT（MyBatis-Plus AUTO 将忽略预设 id，使用 DB 自增）
                        entry.setId(null); // 确保走 DB 自增
                        usageLogMapper.insert(entry);
                        // entry.getId() 现在持有真实 MySQL 自增 id
                        entry.setLitePending(false);
                    } else {
                        usageLogMapper.updateById(entry);
                    }
                    writeDebugLog(debugLogMapper, entry);
                }
                session.flushStatements();
                session.commit();
            } catch (RuntimeException e) {
                rollbackQuietly(session);
                throw e;
            }
        }
    }

    private static void writeDebugLog(DebugLogMapper debugLogMapper, UsageLog entry) {
        DebugLog debugLog = entry.getDebugLog();
        if (debugLog == null) return;
        debugLog.setUsageLogId(entry.getId());
        if (debugLog.getCreatedAt() == null) {
            debugLog.setCreatedAt(LocalDateTime.now(ZoneOffset.UTC));
        }
        debugLogMapper.upsert(debugLog);
    }

    private static void rollbackQuietly(SqlSession session) {
        try {
            session.rollback();
        } catch (RuntimeException ignored) {
            // 保留原始写入异常，rollback 失败会由连接池/数据库指标继续暴露。
        }
    }
}
