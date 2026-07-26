package com.banlan.prismgate.core.router;

import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * LB 轮询计数：可选 Redis 分布式 INCR，失败降级本地 AtomicInteger。
 * 在 ChannelService 的 boundedElastic 同步路径中调用（允许短超时 block）。
 * Full 模式：Redis 分布式 INCR。Lite 模式（无 Redis Bean）：纯本地 AtomicInteger。
 *
 * <p><b>区间预留</b>：调用方只用 {@code floorMod(seq, N)} 做轮询，即序号只需「连续递增」，
 * 绝对值和跳空都无所谓。因此一次 {@code INCRBY BLOCK_SIZE} 预留一段序号在本地发放，
 * 把每请求一次 Redis 往返摊薄为每 {@value #BLOCK_SIZE} 请求一次。实例重启会丢弃未用完的
 * 区间，只是让序号跳空，不影响轮询均匀性；各实例区间互不重叠，全局分布仍然均衡。
 */
@Slf4j
@Component
public class LoadBalanceCounter {

    private static final Duration REDIS_TIMEOUT = Duration.ofMillis(80);
    private static final String KEY_PREFIX = "lb:counter:";
    /** 单次预留的序号个数。越大越省往返，重启浪费也越多。 */
    private static final int BLOCK_SIZE = 64;
    /** 预留失败后的静默期：避免 Redis 故障时每个请求都排队等一次 80ms 超时。 */
    private static final long COOLDOWN_NANOS = Duration.ofSeconds(5).toNanos();

    private final ReactiveStringRedisTemplate redisTemplate;
    private final boolean distributed;
    private final ConcurrentHashMap<String, AtomicInteger> local = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, Reservation> reservations = new ConcurrentHashMap<>();
    private final AtomicLong degradeCount = new AtomicLong(0);

    /** 某个 groupKey 当前持有的本地序号区间 [next, end)。 */
    private static final class Reservation {
        long next;
        long end;
        long cooldownUntil;
    }

    /**
     * Full 模式构造（Redis Bean 存在时）。Lite 模式（无 Redis Bean）时
     * redisTemplate 为 null，自动退化本地。
     */
    public LoadBalanceCounter(
            @Autowired(required = false) ReactiveStringRedisTemplate redisTemplate,
            @Value("${gateway.load-balance.distributed:true}") boolean distributed) {
        this.redisTemplate = redisTemplate;
        this.distributed = redisTemplate != null ? distributed : false;
    }

    /** 返回单调递增序号（从 0 起可用于 floorMod）。 */
    public long next(String groupKey) {
        if (groupKey == null) groupKey = "_";
        if (distributed && redisTemplate != null) {
            Long seq = nextReserved(groupKey);
            if (seq != null) {
                return seq;
            }
        }
        return local.computeIfAbsent(groupKey, k -> new AtomicInteger(0)).getAndIncrement();
    }

    /** 从预留区间取号；区间用尽则续订。返回 null 表示需降级本地。 */
    private Long nextReserved(String groupKey) {
        Reservation r = reservations.computeIfAbsent(groupKey, k -> new Reservation());
        synchronized (r) {
            if (r.next < r.end) {
                return r.next++;
            }
            if (System.nanoTime() < r.cooldownUntil) {
                return null;  // 静默期内不再打 Redis
            }
            try {
                // INCRBY 返回累加后的值，即本次区间的上界（不含）
                Long end = redisTemplate.opsForValue()
                        .increment(KEY_PREFIX + groupKey, BLOCK_SIZE)
                        .block(REDIS_TIMEOUT);
                if (end != null) {
                    r.next = end - BLOCK_SIZE;
                    r.end = end;
                    return r.next++;
                }
            } catch (Exception e) {
                long n = degradeCount.incrementAndGet();
                if (n == 1L) {
                    log.error("LB counter degraded to local (REDIS): {}", e.toString());
                } else if (n % 100 == 0) {
                    log.warn("LB counter local degrade #{}", n);
                }
            }
            r.cooldownUntil = System.nanoTime() + COOLDOWN_NANOS;
            return null;
        }
    }
}
