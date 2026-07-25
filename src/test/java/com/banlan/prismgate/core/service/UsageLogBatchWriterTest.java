package com.banlan.prismgate.core.service;

import com.banlan.prismgate.infra.entity.DebugLog;
import com.banlan.prismgate.infra.entity.UsageLog;
import com.banlan.prismgate.infra.mapper.DebugLogMapper;
import com.banlan.prismgate.infra.mapper.UsageLogMapper;
import org.apache.ibatis.session.ExecutorType;
import org.apache.ibatis.session.SqlSession;
import org.apache.ibatis.session.SqlSessionFactory;
import org.junit.jupiter.api.Test;
import org.mockito.InOrder;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class UsageLogBatchWriterTest {

    @Test
    void writeBatch_usesOneBatchSessionAndKeepsDebugAssociation() {
        SqlSessionFactory sessionFactory = mock(SqlSessionFactory.class);
        SqlSession session = mock(SqlSession.class);
        UsageLogMapper usageLogMapper = mock(UsageLogMapper.class);
        DebugLogMapper debugLogMapper = mock(DebugLogMapper.class);
        when(sessionFactory.openSession(ExecutorType.BATCH, false)).thenReturn(session);
        when(session.getMapper(UsageLogMapper.class)).thenReturn(usageLogMapper);
        when(session.getMapper(DebugLogMapper.class)).thenReturn(debugLogMapper);

        UsageLog entry = completedLog(7L);
        DebugLog debugLog = new DebugLog();
        entry.setDebugLog(debugLog);

        new UsageLogBatchWriter(sessionFactory).writeBatch(List.of(entry));

        assertThat(debugLog.getUsageLogId()).isEqualTo(7L);
        assertThat(debugLog.getCreatedAt()).isNotNull();
        InOrder order = inOrder(usageLogMapper, debugLogMapper, session);
        order.verify(usageLogMapper).updateById(entry);
        order.verify(debugLogMapper).upsert(debugLog);
        order.verify(session).flushStatements();
        order.verify(session).commit();
    }

    @Test
    void writeBatch_rollsBackWhenAnyStatementFails() {
        SqlSessionFactory sessionFactory = mock(SqlSessionFactory.class);
        SqlSession session = mock(SqlSession.class);
        UsageLogMapper usageLogMapper = mock(UsageLogMapper.class);
        when(sessionFactory.openSession(ExecutorType.BATCH, false)).thenReturn(session);
        when(session.getMapper(UsageLogMapper.class)).thenReturn(usageLogMapper);
        when(session.getMapper(DebugLogMapper.class)).thenReturn(mock(DebugLogMapper.class));
        when(usageLogMapper.updateById(any(UsageLog.class)))
                .thenThrow(new IllegalStateException("database unavailable"));

        UsageLogBatchWriter writer = new UsageLogBatchWriter(sessionFactory);

        assertThatThrownBy(() -> writer.writeBatch(List.of(completedLog(8L))))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("database unavailable");
        verify(session).rollback();
        verify(session, never()).commit();
    }

    private static UsageLog completedLog(long id) {
        UsageLog entry = new UsageLog();
        entry.setId(id);
        entry.setStatus(1);
        entry.setStatusCode(200);
        entry.setMessage("ok");
        return entry;
    }
}
