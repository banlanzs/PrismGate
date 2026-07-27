package com.banlan.prismgate.gateway.resilience;

import com.banlan.prismgate.infra.entity.AppUser;
import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.util.Locale;

/**
 * 令牌级限流 / 客户端控制策略的内存视图。
 *
 * <p>仅在系统设置里对应维度的全局开关<b>关闭</b>时被读取；全局开启时调用方直接走全局参数。
 *
 * <p>纯内存、无 DB 访问：限流与并发判定发生在 Reactor 事件循环线程上（Mono 组装阶段同步执行），
 * 这里若查库会阻塞事件循环。缓存由 {@link com.banlan.prismgate.gateway.filter.AuthFilter}
 * 在鉴权成功时写入，而限流永远发生在鉴权之后的同一个请求内（间隔微秒级），因此正常路径必命中。
 * 极端驱逐导致的 miss 按放行处理，与 Redis 不可用时降级放行的取向一致。
 */
@Slf4j
@Service
public class TokenPolicyService {

    /**
     * 归一化后的令牌策略。enabled 为 false 时其余字段无意义。
     */
    public record TokenPolicy(
            boolean userRateEnabled, int userRateMax, int userRateWindow,
            boolean ipRateEnabled, int ipRateMax, int ipRateWindow,
            boolean concurrencyEnabled, int concurrencyMax,
            boolean uaAllowlistEnabled, String uaAllowlist) {
    }

    /** 未知令牌 / 未配置：各维度均不限制。 */
    public static final TokenPolicy NONE =
            new TokenPolicy(false, 0, 0, false, 0, 0, false, 0, false, "");

    /**
     * 容量远大于 AuthFilter 的 userCache（500），确保 prime 后不会在同一请求内被挤掉。
     * TTL 长于鉴权缓存：这里由鉴权路径持续刷新，且令牌变更时 AdminService 会主动失效。
     */
    private final Cache<Long, TokenPolicy> cache = Caffeine.newBuilder()
            .maximumSize(2_000)
            .expireAfterWrite(Duration.ofMinutes(5))
            .build();

    /**
     * 鉴权成功后写入，供随后的限流 / 并发判定读取。
     *
     * @return 该令牌的策略，调用方可直接用于同一请求的 UA 判定
     */
    public TokenPolicy prime(AppUser user) {
        if (user == null || user.getId() == null) return NONE;
        TokenPolicy policy = of(user);
        cache.put(user.getId(), policy);
        return policy;
    }

    /** 读策略；未命中返回 {@link #NONE}（放行）。 */
    public TokenPolicy get(Long userId) {
        if (userId == null) return NONE;
        TokenPolicy policy = cache.getIfPresent(userId);
        return policy != null ? policy : NONE;
    }

    /** 令牌增删改后失效（由 AdminService 调用）。 */
    public void invalidateAll() {
        cache.invalidateAll();
    }

    /**
     * 实体 → 策略。max/window 非正数视为该维度未正确配置，按关闭处理，避免除零或永久拒绝。
     */
    static TokenPolicy of(AppUser u) {
        boolean userRate = isOn(u.getRateUserEnabled()) && positive(u.getRateUserMax()) && positive(u.getRateUserWindow());
        boolean ipRate = isOn(u.getRateIpEnabled()) && positive(u.getRateIpMax()) && positive(u.getRateIpWindow());
        boolean concurrency = isOn(u.getConcurrencyEnabled()) && positive(u.getConcurrencyMax());
        String list = u.getUaAllowlist() == null ? "" : u.getUaAllowlist().trim().toLowerCase(Locale.ROOT);
        return new TokenPolicy(
                userRate, userRate ? u.getRateUserMax() : 0, userRate ? u.getRateUserWindow() : 0,
                ipRate, ipRate ? u.getRateIpMax() : 0, ipRate ? u.getRateIpWindow() : 0,
                concurrency, concurrency ? u.getConcurrencyMax() : 0,
                isOn(u.getUaAllowlistEnabled()), list);
    }

    private static boolean isOn(Integer flag) {
        return flag != null && flag == 1;
    }

    private static boolean positive(Integer value) {
        return value != null && value > 0;
    }
}
