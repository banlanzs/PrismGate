package com.banlan.prismgate.core.router;

import org.junit.jupiter.api.Test;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.data.redis.core.ReactiveValueOperations;
import reactor.core.publisher.Mono;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class LoadBalanceCounterTest {

    /** 无 Redis（Lite 模式）：纯本地连续递增。 */
    @Test
    void next_localModeYieldsConsecutiveSequence() {
        LoadBalanceCounter counter = new LoadBalanceCounter(null, false);
        List<Long> seq = new ArrayList<>();
        for (int i = 0; i < 5; i++) seq.add(counter.next("g"));
        assertThat(seq).containsExactly(0L, 1L, 2L, 3L, 4L);
    }

    /** 分布式模式：一次 INCRBY 预留一段，后续从本地发放，序号必须连续。 */
    @Test
    void next_reservesBlockAndServesLocallyBetweenRoundTrips() {
        AtomicInteger incrCalls = new AtomicInteger();
        AtomicLong redisValue = new AtomicLong();
        LoadBalanceCounter counter = counterWithRedis(delta -> {
            incrCalls.incrementAndGet();
            return redisValue.addAndGet(delta);
        });

        List<Long> seq = new ArrayList<>();
        for (int i = 0; i < 64; i++) seq.add(counter.next("g"));

        // 64 次调用只应打一次 Redis（BLOCK_SIZE=64）
        assertThat(incrCalls.get()).isEqualTo(1);
        assertThat(seq).startsWith(0L, 1L, 2L).endsWith(63L);
        // 轮询只依赖连续性：相邻序号差恒为 1
        for (int i = 1; i < seq.size(); i++) {
            assertThat(seq.get(i) - seq.get(i - 1)).isEqualTo(1L);
        }

        counter.next("g");                       // 第 65 次触发续订
        assertThat(incrCalls.get()).isEqualTo(2);
    }

    /** 不同 groupKey 各自独立预留，互不串号。 */
    @Test
    void next_keepsGroupsIndependent() {
        AtomicLong redisValue = new AtomicLong();
        LoadBalanceCounter counter = counterWithRedis(redisValue::addAndGet);

        long a1 = counter.next("a");
        long b1 = counter.next("b");
        long a2 = counter.next("a");

        assertThat(a2 - a1).isEqualTo(1L);        // a 组内连续
        assertThat(b1).isNotEqualTo(a2);          // b 用的是另一段区间
    }

    /** Redis 故障：降级本地且进入静默期，不再逐请求重试。 */
    @Test
    void next_degradesToLocalAndStopsHammeringRedisOnFailure() {
        AtomicInteger incrCalls = new AtomicInteger();
        LoadBalanceCounter counter = counterWithRedis(delta -> {
            incrCalls.incrementAndGet();
            throw new IllegalStateException("redis down");
        });

        List<Long> seq = new ArrayList<>();
        for (int i = 0; i < 5; i++) seq.add(counter.next("g"));

        assertThat(seq).containsExactly(0L, 1L, 2L, 3L, 4L);  // 本地计数照常连续
        assertThat(incrCalls.get()).isEqualTo(1);             // 只试一次，随后静默
    }

    /** 用 mock Redis 构造 Full 模式计数器；incrBy 行为由入参函数决定。 */
    private static LoadBalanceCounter counterWithRedis(java.util.function.LongUnaryOperator incrBy) {
        ReactiveStringRedisTemplate template = mock(ReactiveStringRedisTemplate.class);
        @SuppressWarnings("unchecked")
        ReactiveValueOperations<String, String> ops = mock(ReactiveValueOperations.class);
        when(template.opsForValue()).thenReturn(ops);
        when(ops.increment(anyString(), anyLong()))
                .thenAnswer(inv -> Mono.fromSupplier(() -> incrBy.applyAsLong(inv.getArgument(1))));
        return new LoadBalanceCounter(template, true);
    }
}
