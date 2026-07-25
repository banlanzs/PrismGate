package com.banlan.prismgate.core.service;

import com.banlan.prismgate.infra.entity.DebugLog;
import com.banlan.prismgate.infra.entity.UsageLog;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 请求完成日志的有界缓冲区。常态路径只做非阻塞入队，由单写者定时或按批刷新；
 * 队列满时退化到 boundedElastic 直写，优先保证 usage_log 不永久停留在“处理中”。
 */
@Slf4j
@Component
public class UsageLogWriteBuffer {

    private final UsageLogBatchWriter writer;
    private final ArrayBlockingQueue<LogEvent> queue;
    private final int capacity;
    private final int batchSize;
    private final long maxBufferedBytes;
    private final Duration shutdownTimeout;
    private final ScheduledExecutorService executor;
    private final ScheduledFuture<?> periodicFlush;
    private final AtomicBoolean accepting = new AtomicBoolean(true);
    private final AtomicBoolean stopped = new AtomicBoolean();
    private final AtomicBoolean flushScheduled = new AtomicBoolean();
    private final AtomicInteger fallbackInFlight = new AtomicInteger();
    private final AtomicLong overflowCount = new AtomicLong();
    private final AtomicLong queuedBytes = new AtomicLong();
    private final Object fallbackMonitor = new Object();
    private final Counter enqueued;
    private final Counter overflow;
    private final Counter flushSuccess;
    private final Counter flushFailure;
    private final Counter fallbackSuccess;
    private final Counter fallbackFailure;
    private final Timer flushDuration;
    private final Timer shutdownDuration;

    @Autowired
    public UsageLogWriteBuffer(
            UsageLogBatchWriter writer,
            MeterRegistry registry,
            @Value("${gateway.log.write-buffer.capacity:512}") int capacity,
            @Value("${gateway.log.write-buffer.batch-size:32}") int batchSize,
            @Value("${gateway.log.write-buffer.flush-interval:200ms}") Duration flushInterval,
            @Value("${gateway.log.write-buffer.shutdown-timeout:5s}") Duration shutdownTimeout,
            @Value("${gateway.log.write-buffer.max-bytes:67108864}") long maxBufferedBytes) {
        if (capacity <= 0) throw new IllegalArgumentException("日志队列容量必须大于 0");
        if (batchSize <= 0) throw new IllegalArgumentException("日志批大小必须大于 0");
        if (maxBufferedBytes <= 0) throw new IllegalArgumentException("日志队列字节预算必须大于 0");
        if (flushInterval == null || flushInterval.isZero() || flushInterval.isNegative()) {
            throw new IllegalArgumentException("日志刷新周期必须大于 0");
        }
        if (shutdownTimeout == null || shutdownTimeout.isZero() || shutdownTimeout.isNegative()) {
            throw new IllegalArgumentException("日志关闭刷新超时必须大于 0");
        }

        this.writer = writer;
        this.capacity = capacity;
        this.batchSize = batchSize;
        this.maxBufferedBytes = maxBufferedBytes;
        this.shutdownTimeout = shutdownTimeout;
        this.queue = new ArrayBlockingQueue<>(capacity);
        this.executor = Executors.newSingleThreadScheduledExecutor(
                Thread.ofPlatform().daemon(true).name("prismgate-log-writer").factory());

        Gauge.builder("prismgate.log.write.queue.depth", queue, ArrayBlockingQueue::size)
                .description("Pending usage log completion events")
                .register(registry);
        Gauge.builder("prismgate.log.write.queue.capacity", this, ignored -> capacity)
                .description("Maximum usage log completion queue capacity")
                .register(registry);
        Gauge.builder("prismgate.log.write.queue.bytes", queuedBytes, AtomicLong::doubleValue)
                .description("Estimated bytes retained by queued usage log completion events")
                .register(registry);
        Gauge.builder("prismgate.log.write.queue.max-bytes", this, ignored -> maxBufferedBytes)
                .description("Maximum estimated bytes retained by queued usage log completion events")
                .register(registry);
        this.enqueued = Counter.builder("prismgate.log.write.enqueued")
                .description("Usage log completion events accepted by the queue")
                .register(registry);
        this.overflow = Counter.builder("prismgate.log.write.overflows")
                .description("Usage log events using direct write because the queue was full or closed")
                .register(registry);
        this.flushSuccess = flushCounter(registry, "success");
        this.flushFailure = flushCounter(registry, "failure");
        this.fallbackSuccess = fallbackCounter(registry, "success");
        this.fallbackFailure = fallbackCounter(registry, "failure");
        this.flushDuration = Timer.builder("prismgate.log.write.flush.duration")
                .description("Usage log batch flush duration")
                .register(registry);
        this.shutdownDuration = Timer.builder("prismgate.log.write.shutdown.duration")
                .description("Usage log buffer shutdown flush duration")
                .register(registry);

        long intervalMillis = Math.max(1L, flushInterval.toMillis());
        this.periodicFlush = executor.scheduleWithFixedDelay(
                this::flushSafely, intervalMillis, intervalMillis, TimeUnit.MILLISECONDS);
    }

    /** 便于单元测试和嵌入式调用的默认字节预算构造器。 */
    public UsageLogWriteBuffer(UsageLogBatchWriter writer,
                               MeterRegistry registry,
                               int capacity,
                               int batchSize,
                               Duration flushInterval,
                               Duration shutdownTimeout) {
        this(writer, registry, capacity, batchSize, flushInterval, shutdownTimeout, 64L * 1024 * 1024);
    }

    /** 非阻塞提交；只有队列溢出时才切换到 boundedElastic 执行直写。 */
    public Mono<Void> submit(UsageLog entry) {
        return Mono.defer(() -> {
            LogEvent event = new LogEvent(entry, estimateBytes(entry));
            if (accepting.get() && tryEnqueue(event)) {
                enqueued.increment();
                if (queue.size() >= batchSize) requestFlush();
                return Mono.empty();
            }

            overflow.increment();
            logOverflow();
            return Mono.fromRunnable(() -> writeFallbackFromOverflow(entry))
                    .subscribeOn(Schedulers.boundedElastic())
                    .then();
        });
    }

    private boolean tryEnqueue(LogEvent event) {
        if (event.bytes() > maxBufferedBytes) return false;
        if (!reserveBytes(event.bytes())) return false;
        if (queue.offer(event)) return true;
        queuedBytes.addAndGet(-event.bytes());
        return false;
    }

    private boolean reserveBytes(long bytes) {
        while (true) {
            long current = queuedBytes.get();
            if (current > maxBufferedBytes - bytes) return false;
            if (queuedBytes.compareAndSet(current, current + bytes)) return true;
        }
    }

    private void requestFlush() {
        if (!flushScheduled.compareAndSet(false, true)) return;
        try {
            executor.execute(() -> {
                try {
                    flushSafely();
                } finally {
                    flushScheduled.set(false);
                    if (queue.size() >= batchSize && accepting.get()) requestFlush();
                }
            });
        } catch (RejectedExecutionException e) {
            flushScheduled.set(false);
        }
    }

    private void flushSafely() {
        try {
            flushOnce();
        } catch (RuntimeException e) {
            log.error("请求日志缓冲刷新出现未处理异常", e);
        }
    }

    private void flushOnce() {
        List<LogEvent> events = new ArrayList<>(Math.min(batchSize, queue.size()));
        queue.drainTo(events, batchSize);
        if (events.isEmpty()) return;
        long drainedBytes = 0;
        List<UsageLog> batch = new ArrayList<>(events.size());
        for (LogEvent event : events) {
            drainedBytes += event.bytes();
            batch.add(event.entry());
        }
        queuedBytes.addAndGet(-drainedBytes);

        Timer.Sample sample = Timer.start();
        try {
            writer.writeBatch(batch);
            flushSuccess.increment();
        } catch (RuntimeException e) {
            flushFailure.increment();
            log.error("请求日志批量写入失败，降级为逐条写入，batchSize={}", events.size(), e);
            for (UsageLog entry : batch) {
                writeFallback(entry);
            }
        } finally {
            sample.stop(flushDuration);
        }
    }

    private void writeFallback(UsageLog entry) {
        try {
            writer.writeBatch(List.of(entry));
            fallbackSuccess.increment();
        } catch (RuntimeException e) {
            fallbackFailure.increment();
            log.error("请求日志降级写入失败，logId={}", entry.getId(), e);
        }
    }

    private void writeFallbackFromOverflow(UsageLog entry) {
        fallbackInFlight.incrementAndGet();
        try {
            writeFallback(entry);
        } finally {
            if (fallbackInFlight.decrementAndGet() == 0) {
                synchronized (fallbackMonitor) {
                    fallbackMonitor.notifyAll();
                }
            }
        }
    }

    private void flushAll() {
        while (!queue.isEmpty()) {
            flushOnce();
        }
    }

    boolean awaitIdle(Duration timeout) {
        return flushAndAwait(timeout);
    }

    /** 清理任务或管理操作删除日志前调用，避免未落库的完成事件与删除竞态。 */
    public boolean flushAndAwait(Duration timeout) {
        if (timeout == null || timeout.isNegative() || timeout.isZero()) return false;
        if (stopped.get()) {
            return queue.isEmpty() && queuedBytes.get() == 0 && fallbackInFlight.get() == 0;
        }
        long deadline = System.nanoTime() + timeout.toNanos();
        try {
            Future<?> future = executor.submit(this::flushAll);
            long remainingNanos = deadline - System.nanoTime();
            if (remainingNanos <= 0) return false;
            future.get(remainingNanos, TimeUnit.NANOSECONDS);
            awaitFallbacks(deadline);
            return queue.isEmpty() && queuedBytes.get() == 0 && fallbackInFlight.get() == 0;
        } catch (Exception e) {
            return false;
        }
    }

    int pending() {
        return queue.size();
    }

    @PreDestroy
    public void shutdown() {
        if (!stopped.compareAndSet(false, true)) return;
        accepting.set(false);
        periodicFlush.cancel(false);

        Timer.Sample sample = Timer.start();
        boolean flushed = false;
        long deadline = System.nanoTime() + shutdownTimeout.toNanos();
        try {
            Future<?> future = executor.submit(this::flushAll);
            long remainingNanos = deadline - System.nanoTime();
            if (remainingNanos > 0) {
                future.get(remainingNanos, TimeUnit.NANOSECONDS);
            } else {
                throw new TimeoutException();
            }
            awaitFallbacks(deadline);
            flushed = queue.isEmpty() && queuedBytes.get() == 0 && fallbackInFlight.get() == 0;
        } catch (TimeoutException e) {
            log.error("请求日志关闭刷新超时，remaining={}", queue.size());
        } catch (Exception e) {
            log.error("请求日志关闭刷新失败，remaining={}", queue.size(), e);
        } finally {
            executor.shutdown();
            if (!flushed) executor.shutdownNow();
            sample.stop(shutdownDuration);
        }
    }

    private void awaitFallbacks(long deadline) {
        synchronized (fallbackMonitor) {
            while (fallbackInFlight.get() > 0) {
                long remainingNanos = deadline - System.nanoTime();
                if (remainingNanos <= 0) return;
                try {
                    TimeUnit.NANOSECONDS.timedWait(fallbackMonitor, remainingNanos);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
        }
    }

    private void logOverflow() {
        long current = overflowCount.incrementAndGet();
        if (current == 1 || current % 100 == 0) {
            log.warn("请求日志缓冲区达到数量/字节上限或正在关闭，退化为直写，overflowCount={}, "
                            + "pending={}, capacity={}, queuedBytes={}, maxBytes={}",
                    current, queue.size(), capacity, queuedBytes.get(), maxBufferedBytes);
        }
    }

    private static int estimateBytes(UsageLog entry) {
        if (entry == null) return 512;
        long bytes = 512;
        bytes += stringBytes(entry.getGatewayModel());
        bytes += stringBytes(entry.getUpstreamModel());
        bytes += stringBytes(entry.getMessage());
        DebugLog debugLog = entry.getDebugLog();
        if (debugLog != null) {
            bytes += stringBytes(debugLog.getReqMethod());
            bytes += stringBytes(debugLog.getReqUrl());
            bytes += stringBytes(debugLog.getReqHeaders());
            bytes += stringBytes(debugLog.getRespHeaders());
            bytes += arrayBytes(debugLog.getReqBody());
            bytes += arrayBytes(debugLog.getRespBody());
        }
        return (int) Math.min(Integer.MAX_VALUE, bytes);
    }

    private static long stringBytes(String value) {
        return value == null ? 0 : (long) value.length() * 2;
    }

    private static long arrayBytes(byte[] value) {
        return value == null ? 0 : value.length;
    }

    private static Counter flushCounter(MeterRegistry registry, String outcome) {
        return Counter.builder("prismgate.log.write.flushes")
                .description("Usage log batch flushes by outcome")
                .tag("outcome", outcome)
                .register(registry);
    }

    private static Counter fallbackCounter(MeterRegistry registry, String outcome) {
        return Counter.builder("prismgate.log.write.fallbacks")
                .description("Usage log direct or per-event fallback writes by outcome")
                .tag("outcome", outcome)
                .register(registry);
    }

    private record LogEvent(UsageLog entry, int bytes) {
    }
}
