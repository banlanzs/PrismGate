package com.banlan.prismgate.admin.service;

import com.banlan.prismgate.infra.entity.AppUser;
import com.banlan.prismgate.infra.entity.UsageLog;
import com.banlan.prismgate.infra.mapper.AppUserMapper;
import com.banlan.prismgate.infra.mapper.UsageLogMapper;
import com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * 未登录门户：凭用户 API Key 查询自身调用情况与余额。
 *
 * <p>数据来源说明：
 * <ul>
 *   <li>调用次数 / Token / 成功率 / RPM / TPM：来自 {@code usage_log}（受时间范围与日志保留策略限制）</li>
 *   <li>Key 余额已用：来自 {@code app_user.used_token}（累计字段，不随日志清理归零）</li>
 * </ul>
 */
@Service
@RequiredArgsConstructor
public class KeyPortalService {

    private static final ZoneOffset CST = ZoneOffset.ofHours(8);

    private final AppUserMapper appUserMapper;
    private final UsageLogMapper usageLogMapper;

    public Mono<java.util.Optional<Map<String, Object>>> queryStatus(String rawApiKey, String range) {
        String apiKey = rawApiKey == null ? "" : rawApiKey.trim();
        String effectiveRange = normalizeRange(range);
        return Mono.fromCallable(() -> java.util.Optional.ofNullable(buildStatus(apiKey, effectiveRange)))
                .subscribeOn(Schedulers.boundedElastic());
    }

    private Map<String, Object> buildStatus(String apiKey, String range) {
        AppUser user = appUserMapper.selectOne(
                new LambdaQueryWrapper<AppUser>().eq(AppUser::getApiKey, apiKey));
        if (user == null || user.getStatus() == null || user.getStatus() != 1) {
            return null;
        }

        LocalDateTime since = parseRangeSince(range);
        LocalDateTime nowUtc = LocalDateTime.now(ZoneOffset.UTC);
        LocalDateTime minuteAgo = nowUtc.minusMinutes(1);

        LambdaQueryWrapper<UsageLog> periodQuery = new LambdaQueryWrapper<UsageLog>()
                .eq(UsageLog::getUserId, user.getId());
        if (since != null) {
            periodQuery.ge(UsageLog::getCreatedAt, since);
        }
        List<UsageLog> periodLogs = usageLogMapper.selectList(periodQuery);

        List<UsageLog> lastMinuteLogs = usageLogMapper.selectList(new LambdaQueryWrapper<UsageLog>()
                .eq(UsageLog::getUserId, user.getId())
                .ge(UsageLog::getCreatedAt, minuteAgo));

        // 库中该用户全部日志条数（不受 range 限制），用于提示“区间无数据但有累计/有历史”
        long allLogCount = usageLogMapper.selectCount(new LambdaQueryWrapper<UsageLog>()
                .eq(UsageLog::getUserId, user.getId()));

        long requestCount = periodLogs.size();
        long successCount = periodLogs.stream().filter(l -> Objects.equals(l.getStatus(), 1)).count();
        long promptTokens = periodLogs.stream().mapToLong(l -> nz(l.getPromptTokens())).sum();
        long completionTokens = periodLogs.stream().mapToLong(l -> nz(l.getCompletionTokens())).sum();
        long totalTokens = periodLogs.stream().mapToLong(l -> nz(l.getTotalTokens())).sum();
        double successRate = requestCount == 0 ? 0.0 : (double) successCount / requestCount;

        long minuteRequests = lastMinuteLogs.size();
        long minuteTokens = lastMinuteLogs.stream().mapToLong(l -> nz(l.getTotalTokens())).sum();

        long elapsedMinutes = resolveElapsedMinutes(range, since, periodLogs, nowUtc);
        double avgRpm = (double) requestCount / elapsedMinutes;
        double avgTpm = (double) totalTokens / elapsedMinutes;

        long quota = user.getQuotaToken() == null ? 0L : user.getQuotaToken();
        long used = user.getUsedToken() == null ? 0L : user.getUsedToken();
        boolean unlimited = quota <= 0;
        long remaining = unlimited ? -1L : Math.max(0L, quota - used);

        String hint = null;
        if (requestCount == 0 && used > 0) {
            if (allLogCount == 0) {
                hint = "区间内无调用日志。已用 Token 来自累计配额字段；日志可能已按保留策略清理，或历史调用未写入 usage_log。";
            } else if (since != null) {
                hint = "当前时间范围内无调用记录，但库中仍有 " + allLogCount
                        + " 条历史日志。可切换到「全部」查看；已用 Token 为累计值，不限于本区间。";
            } else {
                hint = "库中暂无与该 Key 关联的调用明细（user_id 匹配为空）。已用 Token 仍来自累计配额字段。";
            }
        }

        Map<String, Object> body = new LinkedHashMap<>();
        body.put("ok", true);
        body.put("keyMask", maskKey(apiKey));
        body.put("status", "active");
        body.put("range", range);
        body.put("requestCount", requestCount);
        body.put("successCount", successCount);
        body.put("successRate", Math.round(successRate * 10000.0) / 10000.0);
        body.put("promptTokens", promptTokens);
        body.put("completionTokens", completionTokens);
        body.put("totalTokens", totalTokens);
        body.put("rpm", minuteRequests);
        body.put("tpm", minuteTokens);
        body.put("avgRpm", Math.round(avgRpm * 100.0) / 100.0);
        body.put("avgTpm", Math.round(avgTpm * 100.0) / 100.0);
        body.put("quotaToken", unlimited ? 0L : quota);
        body.put("usedToken", used);
        body.put("remainingToken", remaining);
        body.put("unlimited", unlimited);
        body.put("allLogCount", allLogCount);
        body.put("statsSource", "usage_log");
        body.put("balanceSource", "app_user.used_token");
        if (hint != null) {
            body.put("hint", hint);
        }
        return body;
    }

    private static long resolveElapsedMinutes(String range, LocalDateTime since,
                                              List<UsageLog> periodLogs, LocalDateTime nowUtc) {
        if (since != null) {
            return Math.max(1, ChronoUnit.MINUTES.between(since, nowUtc));
        }
        // range=all：优先用最早一条日志时间，否则退回 1 分钟
        LocalDateTime earliest = periodLogs.stream()
                .map(UsageLog::getCreatedAt)
                .filter(Objects::nonNull)
                .min(LocalDateTime::compareTo)
                .orElse(null);
        if (earliest == null) {
            return 1L;
        }
        return Math.max(1, ChronoUnit.MINUTES.between(earliest, nowUtc));
    }

    private static String normalizeRange(String range) {
        if (range == null || range.isBlank()) {
            return "all";
        }
        String r = range.trim().toLowerCase();
        return switch (r) {
            case "today", "this_week", "this_month", "yesterday", "all" -> r;
            default -> "all";
        };
    }

    /** @return null 表示不限制起始时间（全部） */
    private static LocalDateTime parseRangeSince(String range) {
        if ("all".equals(range)) {
            return null;
        }
        LocalDate today = LocalDate.now(CST);
        LocalDateTime since;
        if ("yesterday".equals(range)) {
            since = today.minusDays(1).atStartOfDay();
        } else if ("this_week".equals(range)) {
            since = today.minusDays(7).atStartOfDay();
        } else if ("this_month".equals(range)) {
            since = today.withDayOfMonth(1).atStartOfDay();
        } else {
            since = today.atStartOfDay();
        }
        return since.atOffset(CST).withOffsetSameInstant(ZoneOffset.UTC).toLocalDateTime();
    }

    private static long nz(Long v) {
        return v == null ? 0L : v;
    }

    static String maskKey(String key) {
        if (key == null || key.isBlank()) {
            return "******";
        }
        if (key.length() <= 8) {
            return "******";
        }
        int head = Math.min(4, key.length() - 4);
        return key.substring(0, head) + "******" + key.substring(key.length() - 4);
    }
}
