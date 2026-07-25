package com.banlan.prismgate.core.service;

import com.banlan.prismgate.infra.entity.DebugLog;
import com.banlan.prismgate.infra.entity.UsageLog;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import reactor.test.StepVerifier;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

class UsageLogWriteBufferTest {

    @Test
    void submit_flushesWhenBatchSizeIsReachedAndPreservesDebugLog() throws Exception {
        UsageLogBatchWriter writer = mock(UsageLogBatchWriter.class);
        CountDownLatch flushed = new CountDownLatch(1);
        doAnswer(invocation -> {
            flushed.countDown();
            return null;
        }).when(writer).writeBatch(anyList());
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        UsageLogWriteBuffer buffer = new UsageLogWriteBuffer(
                writer, registry, 8, 2, Duration.ofDays(1), Duration.ofSeconds(1));
        try {
            UsageLog first = completedLog(1L);
            DebugLog debugLog = new DebugLog();
            first.setDebugLog(debugLog);

            StepVerifier.create(buffer.submit(first)).verifyComplete();
            StepVerifier.create(buffer.submit(completedLog(2L))).verifyComplete();

            assertThat(flushed.await(1, TimeUnit.SECONDS)).isTrue();
            @SuppressWarnings("unchecked")
            var captor = org.mockito.ArgumentCaptor.forClass(List.class);
            verify(writer).writeBatch(captor.capture());
            assertThat(captor.getValue()).hasSize(2);
            UsageLog capturedFirst = (UsageLog) captor.getValue().get(0);
            assertThat(capturedFirst.getDebugLog()).isSameAs(debugLog);
            assertThat(registry.get("prismgate.log.write.flushes")
                    .tag("outcome", "success").counter().count()).isEqualTo(1.0);
        } finally {
            buffer.shutdown();
        }
    }

    @Test
    void periodicFlush_writesPartialBatch() throws Exception {
        UsageLogBatchWriter writer = mock(UsageLogBatchWriter.class);
        CountDownLatch flushed = new CountDownLatch(1);
        doAnswer(invocation -> {
            flushed.countDown();
            return null;
        }).when(writer).writeBatch(anyList());
        UsageLogWriteBuffer buffer = new UsageLogWriteBuffer(
                writer, new SimpleMeterRegistry(), 8, 8,
                Duration.ofMillis(20), Duration.ofSeconds(1));
        try {
            StepVerifier.create(buffer.submit(completedLog(3L))).verifyComplete();

            assertThat(flushed.await(1, TimeUnit.SECONDS)).isTrue();
            verify(writer).writeBatch(anyList());
        } finally {
            buffer.shutdown();
        }
    }

    @Test
    void fullQueue_fallsBackToDirectWriteAndRecordsOverflow() {
        UsageLogBatchWriter writer = mock(UsageLogBatchWriter.class);
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        UsageLogWriteBuffer buffer = new UsageLogWriteBuffer(
                writer, registry, 1, 2, Duration.ofDays(1), Duration.ofSeconds(1));
        try {
            StepVerifier.create(buffer.submit(completedLog(4L))).verifyComplete();
            StepVerifier.create(buffer.submit(completedLog(5L))).verifyComplete();

            verify(writer).writeBatch(List.of(completedLog(5L)));
            assertThat(registry.get("prismgate.log.write.overflows").counter().count()).isEqualTo(1.0);
        } finally {
            buffer.shutdown();
        }
    }

    @Test
    void byteBudget_fallsBackInsteadOfRetainingLargeDebugPayload() {
        UsageLogBatchWriter writer = mock(UsageLogBatchWriter.class);
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        UsageLogWriteBuffer buffer = new UsageLogWriteBuffer(
                writer, registry, 8, 8, Duration.ofDays(1), Duration.ofSeconds(1), 600);
        try {
            UsageLog entry = completedLog(51L);
            DebugLog debugLog = new DebugLog();
            debugLog.setReqBody(new byte[200]);
            entry.setDebugLog(debugLog);

            StepVerifier.create(buffer.submit(entry)).verifyComplete();

            verify(writer).writeBatch(List.of(entry));
            assertThat(registry.get("prismgate.log.write.queue.bytes").gauge().value()).isZero();
            assertThat(registry.get("prismgate.log.write.overflows").counter().count()).isEqualTo(1.0);
        } finally {
            buffer.shutdown();
        }
    }

    @Test
    void shutdown_flushesRemainingEvents() {
        UsageLogBatchWriter writer = mock(UsageLogBatchWriter.class);
        UsageLogWriteBuffer buffer = new UsageLogWriteBuffer(
                writer, new SimpleMeterRegistry(), 8, 8,
                Duration.ofDays(1), Duration.ofSeconds(1));
        StepVerifier.create(buffer.submit(completedLog(6L))).verifyComplete();

        buffer.shutdown();

        verify(writer).writeBatch(anyList());
        assertThat(buffer.pending()).isZero();
    }

    @Test
    void failedBatch_fallsBackPerEventAndRecordsFailure() {
        UsageLogBatchWriter writer = mock(UsageLogBatchWriter.class);
        doThrow(new IllegalStateException("batch failed"))
                .doNothing()
                .doNothing()
                .when(writer).writeBatch(anyList());
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        UsageLogWriteBuffer buffer = new UsageLogWriteBuffer(
                writer, registry, 8, 2, Duration.ofDays(1), Duration.ofSeconds(1));
        try {
            StepVerifier.create(buffer.submit(completedLog(7L))).verifyComplete();
            StepVerifier.create(buffer.submit(completedLog(8L))).verifyComplete();
            assertThat(buffer.awaitIdle(Duration.ofSeconds(1))).isTrue();

            verify(writer, times(3)).writeBatch(anyList());
            assertThat(registry.get("prismgate.log.write.flushes")
                    .tag("outcome", "failure").counter().count()).isEqualTo(1.0);
        } finally {
            buffer.shutdown();
        }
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
