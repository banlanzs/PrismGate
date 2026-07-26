package com.banlan.prismgate.gateway.resilience;

import com.banlan.prismgate.infra.entity.AppUser;
import com.banlan.prismgate.infra.mapper.AppUserMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

/**
 * 用户 token 配额：检查 quota_token 是否耗尽 + 累加 used_token。
 *
 * <p>语义约定：
 *   - quota_token &lt;= 0（或 null）视为不限额；
 *   - quota_token &gt; 0 时，used_token &gt;= quota_token 即耗尽，拒绝新请求。
 * 累加走原子 SQL（used_token = used_token + n），fire-and-forget，不阻塞主链路。
 * DB 异常降级放行（与 RateLimiter 一致，不因治理组件故障阻断业务）。
 *
 * <p><b>已知限制 — 软配额（TOCTOU）</b>：{@code hasQuota} 先查再由 {@code addUsedTokens} 后扣，
 * 并发高峰下可能短暂超额（两个请求同时通过检查，都完成后 used 超 quota）。
 * 生产环境需改为原子预扣：{@code UPDATE app_user SET used_token = used_token + ? WHERE id = ? AND used_token + ? <= quota_token}，
 * 单条 SQL 保证一致性。当前 MVP 单机部署，软限制可接受。
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class QuotaService {

    private final AppUserMapper appUserMapper;

    /** 是否仍有配额。quota&lt;=0 不限额；查不到用户放行（鉴权已过）；DB 异常降级放行。 */
    public Mono<Boolean> hasQuota(Long userId) {
        if (userId == null) {
            return Mono.just(true);
        }
        return Mono.fromCallable(() -> {
                    AppUser user = appUserMapper.selectById(userId);
                    if (user == null || user.getQuotaToken() == null || user.getQuotaToken() <= 0) {
                        return true; // 不限额 / 无此用户
                    }
                    long used = user.getUsedToken() == null ? 0 : user.getUsedToken();
                    return used < user.getQuotaToken();
                })
                .subscribeOn(Schedulers.boundedElastic())
                .onErrorReturn(true);
    }

    /** 累加已用 token（原子 SQL，fire-and-forget）。tokens&lt;=0 或 userId 空时跳过。 */
    public void addUsedTokens(Long userId, long tokens) {
        if (userId == null || tokens <= 0) {
            return;
        }
        Mono.fromRunnable(() -> appUserMapper.addUsedToken(userId, tokens))
                .subscribeOn(Schedulers.boundedElastic())
                .doOnError(e -> log.warn("addUsedTokens failed for userId={}: {}", userId, e.toString()))
                .onErrorComplete()
                .subscribe();
    }

    /** 是否仍有请求次数配额。quota&lt;=0 不限额。 */
    public Mono<Boolean> hasRequestQuota(Long userId) {
        if (userId == null) {
            return Mono.just(true);
        }
        return Mono.fromCallable(() -> {
                    AppUser user = appUserMapper.selectById(userId);
                    if (user == null || user.getQuotaRequests() == null || user.getQuotaRequests() <= 0) {
                        return true; // 不限额 / 无此用户
                    }
                    long used = user.getUsedRequests() == null ? 0 : user.getUsedRequests();
                    return used < user.getQuotaRequests();
                })
                .subscribeOn(Schedulers.boundedElastic())
                .onErrorReturn(true);
    }

    /** 累加请求计数（原子 SQL，每次 +1，fire-and-forget）。 */
    public void addUsedRequest(Long userId) {
        if (userId == null) {
            return;
        }
        Mono.fromRunnable(() -> appUserMapper.addUsedRequest(userId))
                .subscribeOn(Schedulers.boundedElastic())
                .doOnError(e -> log.warn("addUsedRequest failed for userId={}: {}", userId, e.toString()))
                .onErrorComplete()
                .subscribe();
    }
}
