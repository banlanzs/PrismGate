package com.banlan.llmgateway.core.service;

import com.banlan.llmgateway.infra.entity.UsageLog;
import com.banlan.llmgateway.infra.mapper.UsageLogMapper;
import com.banlan.llmgateway.core.ir.UnifiedUsage;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.time.LocalDateTime;
import java.time.ZoneOffset;

/**
 * 用量记录: 异步落盘到 usage_log 表.
 * fire-and-forget: 不阻塞响应, 失败只 log 不影响主链路.
 * 异步用 Mono.fromRunnable + boundedElastic (与 AuthFilter 阻塞 DB 调用处理一致),
 *   不用 CompletableFuture (CLAUDE.md 避坑 11: WebFlux 响应式不混虚拟线程).
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class UsageService {

    private final UsageLogMapper usageLogMapper;

    /**
     * 异步记录一次请求用量.
     * usage 为 null 时不记 token (透传路径不解析上游响应).
     */
    public void record(Long userId, Long channelId, String ingress, String egress,
                       String gatewayModel, String upstreamModel,
                       UnifiedUsage usage, long latencyMs, boolean success,
                       String userAgent, String clientIp) {
        UsageLog logEntry = new UsageLog();
        logEntry.setUserId(userId);
        logEntry.setChannelId(channelId);
        logEntry.setIngressProtocol(ingress);
        logEntry.setEgressProtocol(egress);
        logEntry.setGatewayModel(gatewayModel);
        logEntry.setUpstreamModel(upstreamModel);
        if (usage != null) {
            logEntry.setPromptTokens(usage.getPromptTokens());
            logEntry.setCompletionTokens(usage.getCompletionTokens());
            logEntry.setTotalTokens(usage.getTotalTokens());
        }
        logEntry.setLatencyMs((int) Math.min(latencyMs, Integer.MAX_VALUE));
        logEntry.setStatus(success ? 1 : 0);
        logEntry.setUserAgent(userAgent);
        logEntry.setClientIp(clientIp);
        logEntry.setCreatedAt(LocalDateTime.now(ZoneOffset.UTC));

        Mono.fromRunnable(() -> {
                    try {
                        usageLogMapper.insert(logEntry);
                    } catch (Exception e) {
                        log.warn("usage log insert failed: {}", e.getMessage());
                    }
                })
                .subscribeOn(Schedulers.boundedElastic())
                .subscribe();
    }
}
