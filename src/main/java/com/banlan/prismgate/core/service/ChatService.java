package com.banlan.prismgate.core.service;

import com.banlan.prismgate.gateway.resilience.CacheKeyBuilder;
import com.banlan.prismgate.gateway.resilience.ConcurrencyGuard;
import com.banlan.prismgate.core.codec.CodecRegistry;
import com.banlan.prismgate.core.codec.RequestCodec;
import com.banlan.prismgate.core.codec.ResponseCodec;
import com.banlan.prismgate.core.codec.StreamCodec;
import com.banlan.prismgate.core.codec.impl.anthropic.AnthropicCodec;
import com.banlan.prismgate.core.codec.impl.gemini.GeminiCodec;
import com.banlan.prismgate.core.codec.impl.openai.OpenAIChatCodec;
import com.banlan.prismgate.core.codec.impl.openai.OpenAIResponsesCodec;
import com.banlan.prismgate.gateway.exception.ClientSafeErrors;
import com.banlan.prismgate.gateway.exception.GatewayException;
import com.banlan.prismgate.admin.dto.SelectedChannel;
import com.banlan.prismgate.core.router.ChannelKeyService;
import com.banlan.prismgate.core.router.ChannelMetricsService;
import com.banlan.prismgate.core.router.KeySelector;
import com.banlan.prismgate.infra.entity.Channel;
import com.banlan.prismgate.infra.entity.ChannelKey;
import com.banlan.prismgate.infra.entity.DebugLog;
import com.banlan.prismgate.gateway.resilience.HealthService;
import com.banlan.prismgate.gateway.resilience.QuotaService;
import com.banlan.prismgate.gateway.resilience.RateLimiter;
import com.banlan.prismgate.gateway.resilience.ResponseCache;
import com.banlan.prismgate.gateway.resilience.SettingService;
import com.banlan.prismgate.core.ir.UnifiedChatRequest;
import com.banlan.prismgate.core.ir.UnifiedUsage;
import com.banlan.prismgate.core.ir.UnifiedChatResponse;
import com.banlan.prismgate.core.ir.UnifiedStreamChunk;
import com.banlan.prismgate.infra.config.WebClientProvider;
import com.banlan.prismgate.infra.entity.UsageLog;
import com.banlan.prismgate.infra.metrics.GatewayRequestMetrics;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.http.codec.ServerSentEvent;
import org.springframework.stereotype.Service;
import org.springframework.web.reactive.function.client.ClientResponse;
import org.springframework.web.reactive.function.client.WebClient;
import org.springframework.web.reactive.function.client.WebClientResponseException;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.SignalType;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

@Slf4j
@Service
@RequiredArgsConstructor
public class ChatService {

    private final ChannelService channelService;
    private final WebClient webClient;
    private final ObjectMapper objectMapper;
    private final CodecRegistry codecRegistry;
    private final LogService logService;
    private final HealthService healthService;
    private final ResponseCache responseCache;
    private final CacheKeyBuilder cacheKeyBuilder;
    private final RateLimiter rateLimiter;
    private final SettingService settingService;
    private final QuotaService quotaService;
    private final ChannelMetricsService channelMetrics;
    private final ChannelKeyService keyService;
    private final KeySelector keySelector;
    private final ConcurrencyGuard concurrencyGuard;

    /** 可选运行指标：单测/精简嵌入场景未提供时不影响请求链路。 */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private GatewayRequestMetrics requestMetrics;

    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private WebClientProvider webClientProvider;

    private static final ParameterizedTypeReference<ServerSentEvent<String>> SSE_TYPE =
            new ParameterizedTypeReference<>() {};
    private static final int DEBUG_BODY_LIMIT = 512 * 1024;
    /** usage_log.request_body 截断上限（UTF-8 字符数），平衡排障信息与存储成本。 */
    private static final int REQUEST_BODY_MAX_CHARS = 65536;

    /**
     * 非流式: ingress == egress 透传 (W2), 否则走 IR 转换链路.
     * 请求开始即插入一条 status=2(处理中) 日志，完成/失败时更新同一条（对标 ccLoad 实时日志模型）.
     */
    public Mono<String> chatNonStream(String ingressProto, String rawBody, Long userId,
                                      String userAgent, String clientIp) {
        return chatNonStream(ingressProto, rawBody, userId, userAgent, clientIp, HttpHeaders.EMPTY);
    }

    /**
     * 已完成入口解析的非流式请求。Controller 使用此入口，避免再次解析请求体。
     */
    public Mono<String> chatNonStreamContext(String ingressProto, ChatRequestContext request,
                                             Long userId, String userAgent, String clientIp) {
        return executeNonStream(ingressProto, request, userId, userAgent, clientIp, "proxy");
    }

    /**
     * 非流式：列出候选渠道后按序 failover。
     * <p>
     * 失败处理（参考 ccLoad classifier）：
     * <ul>
     *   <li>5xx / 网络 / 401/402/403/429 → 记 health 失败 + 切下一个候选</li>
     *   <li>其他 4xx → 客户端错误，不 failover，直接返回</li>
     *   <li>全部候选失败 → 返 502 给 CLI（此时才透传错误）</li>
     * </ul>
     * 计费/日志：每个候选失败都更新同一条 usage_log（最后一条为最终结果），成功时记录 token。
     */
    public Mono<String> chatNonStream(String ingressProto, String rawBody, Long userId,
                                      String userAgent, String clientIp, HttpHeaders clientHeaders) {
        return chatNonStream(ingressProto, rawBody, userId, userAgent, clientIp, clientHeaders, "proxy");
    }

    public Mono<String> chatNonStream(String ingressProto, String rawBody, Long userId,
                                      String userAgent, String clientIp, HttpHeaders clientHeaders,
                                      String logSource) {
        final ChatRequestContext request;
        try {
            request = ChatRequestContext.parse(objectMapper, rawBody, clientHeaders);
        } catch (GatewayException e) {
            return Mono.error(e);
        }
        return executeNonStream(ingressProto, request, userId, userAgent, clientIp, logSource);
    }

    private Mono<String> executeNonStream(String ingressProto, ChatRequestContext request, Long userId,
                                          String userAgent, String clientIp, String logSource) {
        String permit = concurrencyGuard.acquire(userId, clientIp);
        if (permit == null) return concurrencyGuard.exceeded();
        long startNano = System.nanoTime();
        beginRouteMetrics();
        return checkRateAndQuota(userId, clientIp).doOnSuccess(v -> recordRequestQuotaUsage(userId)).then(
                parseModelAndList(request, userId, false)
                        .flatMap(candidates -> buildCtx(candidates.get(0), request)
                                .flatMap(seedCtx -> {
                                    UsageLog seed = buildUsageLog(userId, seedCtx, ingressProto, seedCtx.channel().getProtocol(),
                                            null, false, resolveKeyValue(seedCtx), userAgent, clientIp, logSource,
                                            request.rawBody());
                                    return logService.logStart(seed)
                                            .flatMap(logId -> tryNonStreamChannels(
                                                    ingressProto, candidates, 0, logId, startNano, userId,
                                                    userAgent, clientIp, request, null));
                                })))
                .doFinally(sig -> {
                    finishRouteMetrics(ingressProto, false, startNano, sig);
                    concurrencyGuard.release(permit);
                });
    }

    /**
     * 非流式测试场请求：固定使用指定渠道，但仍复用正常请求的配额、日志、编解码和错误处理。
     */
    public Mono<String> chatNonStreamForChannel(String ingressProto, String rawBody, Long userId,
                                                 String userAgent, String clientIp,
                                                 HttpHeaders clientHeaders, Long channelId) {
        return chatNonStreamForChannel(ingressProto, rawBody, userId, userAgent, clientIp,
                clientHeaders, channelId, "proxy");
    }

    public Mono<String> chatNonStreamForChannel(String ingressProto, String rawBody, Long userId,
                                                 String userAgent, String clientIp,
                                                 HttpHeaders clientHeaders, Long channelId,
                                                 String logSource) {
        final ChatRequestContext request;
        try {
            request = ChatRequestContext.parse(objectMapper, rawBody, clientHeaders);
        } catch (GatewayException e) {
            return Mono.error(e);
        }
        return executeNonStreamForChannel(ingressProto, request, userId, userAgent, clientIp, channelId, logSource);
    }

    private Mono<String> executeNonStreamForChannel(String ingressProto, ChatRequestContext request, Long userId,
                                                    String userAgent, String clientIp, Long channelId,
                                                    String logSource) {
        long startNano = System.nanoTime();
        beginRouteMetrics();
        return checkRateAndQuota(userId, clientIp).doOnSuccess(v -> recordRequestQuotaUsage(userId)).then(
                channelService.selectByChannel(channelId, request.gatewayModel())
                        .flatMap(selected -> buildCtx(selected, request)
                                .flatMap(seedCtx -> {
                                    UsageLog seed = buildUsageLog(userId, seedCtx, ingressProto,
                                            seedCtx.channel().getProtocol(), null, false,
                                            resolveKeyValue(seedCtx), userAgent, clientIp, logSource,
                                            request.rawBody());
                                    return logService.logStart(seed)
                                            .flatMap(logId -> tryNonStreamChannels(
                                                    ingressProto, List.of(selected), 0, logId, startNano, userId,
                                                    userAgent, clientIp, request, null));
                                })))
                .doFinally(sig -> finishRouteMetrics(ingressProto, false, startNano, sig));
    }

    private Mono<String> tryNonStreamChannels(String ingressProto, List<SelectedChannel> candidates, int idx,
                                             Long logId, long startNano, Long userId,
                                             String userAgent, String clientIp, ChatRequestContext request,
                                             Throwable lastError) {
        if (idx >= candidates.size()) {
            int code = extractStatus(lastError) != null ? extractStatus(lastError) : 502;
            // usage_log 保留内部摘要；对外固定安全文案
            String internal = lastError != null ? errSummary(lastError) : "all channels failed";
            int latency = (int) Math.min(latencyMs(startNano), Integer.MAX_VALUE);
            logService.logComplete(fail(logId, code, internal, latency)).subscribe();
            return Mono.error(new GatewayException(502, "upstream_error", "all_channels_failed",
                    ClientSafeErrors.publicAllChannelsFailed(), internal));
        }

        return buildCtx(candidates.get(idx), request)
                .flatMap(ctx -> runNonStreamAttempt(ingressProto, candidates, idx, logId, startNano, userId,
                        userAgent, clientIp, request, ctx));
    }

    private Mono<String> runNonStreamAttempt(String ingressProto, List<SelectedChannel> candidates, int idx,
                                            Long logId, long startNano, Long userId,
                                            String userAgent, String clientIp, ChatRequestContext request,
                                            SelectedContext ctx) {
        String egress = ctx.channel().getProtocol();
        boolean passthrough = ingressProto.equals(egress);
        AtomicInteger upstreamStatus = new AtomicInteger(0);
        DebugLogPolicy.CaptureMode captureMode = DebugLogPolicy.mode(settingService,
                logId == null ? -1L : logId);
        boolean captureBodies = captureMode.capturesBodies();
        int bodyLimit = DebugLogPolicy.bodyLimitBytes(settingService, captureMode);
        DebugHeaders debugHeaders = captureBodies ? new DebugHeaders() : null;
        DebugExchange debugExchange = captureBodies ? new DebugExchange() : null;
        Long channelId = ctx.channel().getId();
        channelMetrics.acquire(channelId);

        Mono<String> attempt;
        if (passthrough) {
            attempt = proxyNonStreamPassthrough(ctx, debugHeaders, upstreamStatus, debugExchange);
        } else {
            attempt = proxyNonStreamCrossProtocol(ingressProto, egress, ctx, logId,
                    startNano, userId, userAgent, clientIp, upstreamStatus,
                    captureMode, debugHeaders, debugExchange);
        }

        Mono<String> timedAttempt = Mono.defer(() -> {
            long upstreamStart = System.nanoTime();
            return attempt.doFinally(sig -> finishUpstreamMetrics(egress, false, upstreamStart, sig));
        });

        final int currentIdx = idx;
        return timedAttempt
                .doOnNext(r -> {
                    int latency = (int) Math.min(latencyMs(startNano), Integer.MAX_VALUE);
                    if (passthrough) {
                        UnifiedUsage usage = parseUsageFromRaw(r, egress);
                        UsageLog update = ok(logId, latency, latency, usage,
                                request.gatewayModel(), ctx.upstreamModel());
                        DebugLogPolicy.attach(update, captureMode, false, () -> buildDebugLog(
                                logId, "POST", debugExchange.url, debugExchange.reqBody,
                                debugHeaders.statusOr(200), debugExchange.respBody, debugHeaders, bodyLimit));
                        logService.logComplete(update).subscribe();
                        if (usage != null) recordQuotaUsage(userId, usage);
                    }
                    // 跨协议成功日志/配额在 proxyNonStreamCrossProtocol 内（含 usage）
                    healthService.recordSuccess(ctx.channel());
                    channelMetrics.recordSuccess(channelId, latency);
                    // W13: Key 级成功计数 (selectedKey=null 表示走 channel.apiKey fallback, 不记)
                    if (ctx.selectedKey() != null && ctx.selectedKey().getId() != null) {
                        keyService.recordSuccess(ctx.selectedKey());
                    }
                })
                .doFinally(sig -> channelMetrics.release(channelId))
                .onErrorResume(e -> {
                    if (currentIdx < candidates.size() - 1 && isFailoverable(e)) {
                        log.debug("channel {} failed ({}), failover to next", channelId, e.toString());
                    }
                    Integer code = extractStatus(e);
                    int latency = (int) Math.min(latencyMs(startNano), Integer.MAX_VALUE);
                    if (healthService.isChannelLevelFailure(code)) {
                        healthService.recordFailure(channelId, code);
                        channelMetrics.recordFailure(channelId, latency, healthService.categorizeError(code));
                    }
                    // W13: Key 级失败计数 (双计: channel-level 与 key-level 独立熔断)
                    if (ctx.selectedKey() != null && ctx.selectedKey().getId() != null) {
                        keyService.recordFailure(ctx.selectedKey().getId(), code);
                    }
                    if (isFailoverable(e) && currentIdx < candidates.size() - 1) {
                        return tryNonStreamChannels(ingressProto, candidates, currentIdx + 1, logId, startNano,
                                userId, userAgent, clientIp, request, e);
                    }
                    int statusCode = code != null && code != 0 ? code : 502;
                    UsageLog update = fail(logId, statusCode, errSummary(e), latency);
                    DebugLogPolicy.attach(update, captureMode, true, () -> buildDebugLog(
                            logId, "POST", debugExchange.url, debugExchange.reqBody,
                            debugHeaders.statusOr(statusCode),
                            debugExchange.respBody != null ? debugExchange.respBody : errorResponseBody(e),
                            debugHeaders, bodyLimit));
                    logService.logComplete(update).subscribe();
                    if (e instanceof GatewayException) {
                        return Mono.error(e);
                    }
                    // hitUrl 仅用于内部日志摘要（errSummary 已写 usage_log），不进入对外 message
                    String hitUrl = ctx.channel().getBaseUrl() + " [channelId=" + channelId
                            + ", name=" + ctx.channel().getName() + "]";
                    log.warn("non-stream channel failed: {}",
                            ClientSafeErrors.internalUnreachable(
                                    e.getMessage(), hitUrl, ctx.channel()));
                    return Mono.error(toGatewayException(e, ctx.channel(), hitUrl));
                })
                .doOnCancel(() -> recordCancellation(logId, startNano, upstreamStatus, channelId, null, false));
    }

    /**
     * 流式: 有序候选 + 建连失败 failover（已向客户端吐出 chunk 后不再切换）。
     * ingress == egress 透传, 否则 IR 流式转换.
     */
    public Flux<ServerSentEvent<String>> chatStream(String ingressProto, String rawBody, Long userId,
                                                     String userAgent, String clientIp) {
        return chatStream(ingressProto, rawBody, userId, userAgent, clientIp, HttpHeaders.EMPTY);
    }

    /**
     * 已完成入口解析的流式请求。Controller 使用此入口，避免再次解析请求体。
     */
    public Flux<ServerSentEvent<String>> chatStreamContext(String ingressProto, ChatRequestContext request,
                                                           Long userId, String userAgent, String clientIp) {
        return executeStream(ingressProto, request, userId, userAgent, clientIp, "proxy");
    }

    public Flux<ServerSentEvent<String>> chatStream(String ingressProto, String rawBody, Long userId,
                                                     String userAgent, String clientIp, HttpHeaders clientHeaders) {
        return chatStream(ingressProto, rawBody, userId, userAgent, clientIp, clientHeaders, "proxy");
    }

    public Flux<ServerSentEvent<String>> chatStream(String ingressProto, String rawBody, Long userId,
                                                     String userAgent, String clientIp, HttpHeaders clientHeaders,
                                                     String logSource) {
        final ChatRequestContext request;
        try {
            request = ChatRequestContext.parse(objectMapper, rawBody, clientHeaders);
        } catch (GatewayException e) {
            return Flux.error(e);
        }
        return executeStream(ingressProto, request, userId, userAgent, clientIp, logSource);
    }

    private Flux<ServerSentEvent<String>> executeStream(String ingressProto, ChatRequestContext request,
                                                        Long userId, String userAgent, String clientIp,
                                                        String logSource) {
        String permit = concurrencyGuard.acquire(userId, clientIp);
        if (permit == null) return Flux.error(concurrencyGuard.exceededException());
        long startNano = System.nanoTime();
        beginRouteMetrics();
        return checkRateAndQuota(userId, clientIp).doOnSuccess(v -> recordRequestQuotaUsage(userId)).thenMany(
                parseModelAndList(request, userId, true)
                        .flatMapMany(candidates -> buildCtx(candidates.get(0), request)
                                .flatMapMany(seedCtx -> {
                                    UsageLog seed = buildUsageLog(userId, seedCtx, ingressProto, seedCtx.channel().getProtocol(),
                                            null, true, resolveKeyValue(seedCtx), userAgent, clientIp, logSource,
                                            request.rawBody());
                                    return logService.logStart(seed)
                                            .flatMapMany(logId -> tryStreamChannels(
                                                    ingressProto, candidates, 0, logId, startNano, userId,
                                                    userAgent, clientIp, request, null));
                                })))
                .doFinally(sig -> {
                    finishRouteMetrics(ingressProto, true, startNano, sig);
                    concurrencyGuard.release(permit);
                });
    }

    /**
     * 流式测试场请求：固定使用指定渠道，仍复用配额、日志、编解码与取消处理。
     */
    public Flux<ServerSentEvent<String>> chatStreamForChannel(String ingressProto, String rawBody, Long userId,
                                                              String userAgent, String clientIp,
                                                              HttpHeaders clientHeaders, Long channelId) {
        return chatStreamForChannel(ingressProto, rawBody, userId, userAgent, clientIp,
                clientHeaders, channelId, "proxy");
    }

    public Flux<ServerSentEvent<String>> chatStreamForChannel(String ingressProto, String rawBody, Long userId,
                                                              String userAgent, String clientIp,
                                                              HttpHeaders clientHeaders, Long channelId,
                                                              String logSource) {
        final ChatRequestContext request;
        try {
            request = ChatRequestContext.parse(objectMapper, rawBody, clientHeaders);
        } catch (GatewayException e) {
            return Flux.error(e);
        }
        return executeStreamForChannel(ingressProto, request, userId, userAgent, clientIp, channelId, logSource);
    }

    private Flux<ServerSentEvent<String>> executeStreamForChannel(String ingressProto, ChatRequestContext request,
                                                                  Long userId, String userAgent, String clientIp,
                                                                  Long channelId, String logSource) {
        long startNano = System.nanoTime();
        beginRouteMetrics();
        return checkRateAndQuota(userId, clientIp).doOnSuccess(v -> recordRequestQuotaUsage(userId)).thenMany(
                channelService.selectByChannel(channelId, request.gatewayModel())
                        .flatMapMany(selected -> buildCtx(selected, request)
                                .flatMapMany(seedCtx -> {
                                    UsageLog seed = buildUsageLog(userId, seedCtx, ingressProto,
                                            seedCtx.channel().getProtocol(), null, true,
                                            resolveKeyValue(seedCtx), userAgent, clientIp, logSource,
                                            request.rawBody());
                                    return logService.logStart(seed)
                                            .flatMapMany(logId -> tryStreamChannels(
                                                    ingressProto, List.of(selected), 0, logId, startNano, userId,
                                                    userAgent, clientIp, request, null));
                                })))
                .doFinally(sig -> finishRouteMetrics(ingressProto, true, startNano, sig));
    }

    /**
     * 流式按序尝试候选：仅在「尚未向客户端发出任何 SSE」且错误可 failover 时切下一渠。
     */
    private Flux<ServerSentEvent<String>> tryStreamChannels(String ingressProto, List<SelectedChannel> candidates,
                                                            int idx, Long logId, long startNano, Long userId,
                                                            String userAgent, String clientIp, ChatRequestContext request,
                                                            Throwable lastError) {
        if (idx >= candidates.size()) {
            int code = extractStatus(lastError) != null ? extractStatus(lastError) : 502;
            String internal = lastError != null ? errSummary(lastError) : "all channels failed";
            int latency = (int) Math.min(latencyMs(startNano), Integer.MAX_VALUE);
            logService.logComplete(fail(logId, code, internal, latency)).subscribe();
            return Flux.error(new GatewayException(502, "upstream_error", "all_channels_failed",
                    ClientSafeErrors.publicAllChannelsFailed(), internal));
        }

        return buildCtx(candidates.get(idx), request)
                .flatMapMany(ctx -> runStreamAttempt(ingressProto, candidates, idx, logId, startNano, userId,
                        userAgent, clientIp, request, ctx));
    }

    private Flux<ServerSentEvent<String>> runStreamAttempt(String ingressProto, List<SelectedChannel> candidates, int idx,
                                                           Long logId, long startNano, Long userId,
                                                           String userAgent, String clientIp, ChatRequestContext request,
                                                           SelectedContext ctx) {
        String egress = ctx.channel().getProtocol();
        Long channelId = ctx.channel().getId();
        AtomicInteger upstreamStatus = new AtomicInteger(0);
        AtomicBoolean emitted = new AtomicBoolean(false);
        AtomicReference<UsageLog> preparedFailLog = new AtomicReference<>();
        DebugLogPolicy.CaptureMode captureMode = DebugLogPolicy.mode(settingService,
                logId == null ? -1L : logId);
        int bodyLimit = DebugLogPolicy.bodyLimitBytes(settingService, captureMode);
        RequestSnapshot snapshot = captureMode.capturesBodies()
                ? new RequestSnapshot(ingressProto, egress, ctx,
                        request.clientHeaders(), request.rawBody(), captureMode, bodyLimit)
                : null;
        channelMetrics.acquire(channelId);

        Flux<ServerSentEvent<String>> attempt;
        if (ingressProto.equals(egress)) {
            attempt = streamPassthroughWithLifecycle(ingressProto, ctx, logId, startNano, userId,
                    upstreamStatus, emitted, preparedFailLog, snapshot);
        } else {
            attempt = streamCrossProtocol(ingressProto, egress, ctx, logId, startNano, userId,
                    userAgent, clientIp, upstreamStatus, emitted, snapshot);
        }

        Flux<ServerSentEvent<String>> timedAttempt = Flux.defer(() -> {
            long upstreamStart = System.nanoTime();
            return attempt.doFinally(sig -> finishUpstreamMetrics(egress, true, upstreamStart, sig));
        });

        final int currentIdx = idx;
        return timedAttempt
                .doFinally(sig -> channelMetrics.release(channelId))
                .onErrorResume(e -> {
                    Integer code = extractStatus(e);
                    int latency = (int) Math.min(latencyMs(startNano), Integer.MAX_VALUE);
                    boolean canFailOver = !emitted.get() && isFailoverable(e) && currentIdx < candidates.size() - 1;
                    if (healthService.isChannelLevelFailure(code)) {
                        healthService.recordFailure(channelId, code);
                        channelMetrics.recordFailure(channelId, latency);
                    }
                    // W13: Key 级失败 (双计: channel-level + key-level 各自熔断)
                    if (ctx.selectedKey() != null && ctx.selectedKey().getId() != null) {
                        keyService.recordFailure(ctx.selectedKey().getId(), code);
                    }
                    if (canFailOver) {
                        log.debug("stream channel {} failed ({}), failover to next", channelId, e.toString());
                        return tryStreamChannels(ingressProto, candidates, currentIdx + 1, logId, startNano,
                                userId, userAgent, clientIp, request, e);
                    }
                    if (!emitted.get()) {
                        UsageLog failLog = preparedFailLog.get();
                        if (failLog == null) {
                            int statusCode = code != null && code != 0 ? code : 502;
                            failLog = fail(logId, statusCode, errSummary(e), latency);
                            attachRequestSnapshot(failLog, snapshot, statusCode, errSummary(e));
                        }
                        logService.logComplete(failLog).subscribe();
                    }
                    if (e instanceof GatewayException) {
                        return Flux.error(e);
                    }
                    String hitUrl = ctx.channel().getBaseUrl() + " [channelId=" + channelId
                            + ", name=" + ctx.channel().getName() + "]";
                    log.warn("stream channel failed: {}",
                            ClientSafeErrors.internalUnreachable(
                                    e.getMessage(), hitUrl, ctx.channel()));
                    return Flux.error(toGatewayException(e, ctx.channel(), hitUrl));
                })
                .doOnCancel(() -> recordCancellation(logId, startNano, upstreamStatus, channelId, snapshot, emitted.get()));
    }

    /** 同协议流式透传 + 完成/用量侧写（失败留给 tryStreamChannels failover；debug 失败日志预填）。 */
    private Flux<ServerSentEvent<String>> streamPassthroughWithLifecycle(
            String ingressProto, SelectedContext ctx, Long logId, long startNano, Long userId,
            AtomicInteger upstreamStatus, AtomicBoolean emitted, AtomicReference<UsageLog> preparedFailLog,
            RequestSnapshot snapshot) {
        String egress = ctx.channel().getProtocol();
        boolean captureEnabled = snapshot != null;
        AtomicReference<Long> firstByteNano = new AtomicReference<>();
        AtomicReference<UnifiedUsage> usageRef = new AtomicReference<>();
        boolean includeUsage = OpenAIChatCodec.PROTOCOL.equals(egress)
                || OpenAIResponsesCodec.PROTOCOL.equals(egress);
        String upstreamBody = preparePassthroughBody(ctx, includeUsage);
        String upstreamUrl = ctx.channel().getBaseUrl().replaceAll("/+$", "")
                + streamPath(egress, ctx.upstreamModel());
        if (snapshot != null) {
            snapshot.upstreamUrl = upstreamUrl;
            snapshot.upstreamBody = upstreamBody;
        }
        StringBuilder debugResponse = captureEnabled ? snapshot.responseBuffer() : null;
        DebugHeaders debugHeaders = captureEnabled ? new DebugHeaders() : null;
        Long channelId = ctx.channel().getId();
        return streamPassthrough(ingressProto, ctx, upstreamBody, upstreamUrl, debugHeaders, upstreamStatus)
                .doOnNext(sse -> {
                    emitted.set(true);
                    long firstByte = System.nanoTime();
                    if (firstByteNano.compareAndSet(null, firstByte)) {
                        recordTtftMetrics(ingressProto, firstByte - startNano);
                    }
                    UnifiedUsage u = parseUsageFromStreamSse(sse, egress);
                    if (u != null) usageRef.updateAndGet(current -> mergeUsage(current, u));
                    if (snapshot != null) {
                        snapshot.debugHeaders = debugHeaders;
                        appendDebugSse(debugResponse, sse, snapshot.bodyLimit);
                    }
                })
                .doOnComplete(() -> {
                    int latency = (int) Math.min(latencyMs(startNano), Integer.MAX_VALUE);
                    Integer fbm = firstByteNano.get() != null
                            ? (int) Math.min((firstByteNano.get() - startNano) / 1_000_000, Integer.MAX_VALUE)
                            : null;
                    UsageLog update = ok(logId, latency, fbm, usageRef.get(), ctx.gatewayModel(), ctx.upstreamModel());
                    DebugLogPolicy.attach(update,
                            snapshot != null && snapshot.capturesSuccess()
                                    ? DebugLogPolicy.CaptureMode.FULL : DebugLogPolicy.CaptureMode.NONE,
                            false, () -> buildDebugLog(
                            logId, "POST", upstreamUrl, upstreamBody,
                            debugHeaders.statusOr(200),
                            debugResponse != null ? debugResponse.toString() : null, debugHeaders,
                            snapshot != null ? snapshot.bodyLimit : 0));
                    logService.logComplete(update).subscribe();
                    healthService.recordSuccess(ctx.channel());
                    channelMetrics.recordSuccess(channelId, latency, fbm != null ? fbm : -1);
                    // W13: Key 级成功
                    if (ctx.selectedKey() != null && ctx.selectedKey().getId() != null) {
                        keyService.recordSuccess(ctx.selectedKey());
                    }
                    recordQuotaUsage(userId, usageRef.get());
                })
                .doOnError(e -> {
                    if (preparedFailLog == null) return;
                    int code = extractStatus(e) != null ? extractStatus(e) : 0;
                    int latency = (int) Math.min(latencyMs(startNano), Integer.MAX_VALUE);
                    if (snapshot != null) {
                        snapshot.debugHeaders = debugHeaders;
                        appendDebugError(debugResponse, e, snapshot.bodyLimit);
                    }
                    UsageLog update = fail(logId, code != 0 ? code : 502, errSummary(e), latency);
                    DebugLogPolicy.attach(update,
                            snapshot != null ? snapshot.captureMode : DebugLogPolicy.CaptureMode.NONE,
                            true, () -> buildDebugLog(
                            logId, "POST", upstreamUrl, upstreamBody,
                            debugHeaders.statusOr(code != 0 ? code : 502),
                            debugResponse != null ? debugResponse.toString() : snapshotResponse(snapshot),
                            debugHeaders, snapshot != null ? snapshot.bodyLimit : 0));
                    preparedFailLog.set(update);
                });
    }

    private Flux<ServerSentEvent<String>> streamPassthrough(String proto, SelectedContext ctx,
                                                            String upstreamBody, String url,
                                                            DebugHeaders debugHeaders,
                                                            AtomicInteger upstreamStatus) {
        log.debug("stream passthrough -> {} proto={} upstreamModel={} (gateway={})",
                ctx.channel().getBaseUrl(), proto, ctx.upstreamModel(), ctx.gatewayModel());
        AtomicBoolean emitted = new AtomicBoolean(false);
        final String finalUpstreamBody = upstreamBody;
        WebClient.RequestBodySpec spec = upstreamClient(true).post().uri(url).contentType(MediaType.APPLICATION_JSON);
        spec = applyForwardHeaders(spec, ctx.clientHeaders());
        spec = applyAuth(spec, proto, resolveKeyValue(ctx));
        Flux<ServerSentEvent<String>> stream = spec
                .header("Accept", MediaType.TEXT_EVENT_STREAM_VALUE)
                .bodyValue(finalUpstreamBody)
                .httpRequest(request -> captureRequestHeaders(debugHeaders, request.getHeaders(), finalUpstreamBody))
                .exchangeToFlux(response -> {
                    upstreamStatus.set(response.statusCode().value());
                    captureResponseHeaders(debugHeaders, response);
                    if (response.statusCode().isError()) {
                        return response.createException().flatMapMany(Flux::error);
                    }
                    return response.bodyToFlux(SSE_TYPE);
                })
                .filter(sse -> !"[DONE]".equals(sse.data()))
                .concatMap(sse -> {
                    String upstreamError = UpstreamErrorPayload.detectInStreamEvent(sse, objectMapper);
                    if (upstreamError != null) {
                        return Flux.error(upstreamErrorResponse(upstreamError));
                    }
                    emitted.set(true);
                    return Flux.just(sse);
                })
                .onErrorResume(e -> {
                    if (emitted.get()) {
                        log.warn("stream interrupted after emit: {}", e.toString());
                        return Flux.just(ServerSentEvent.<String>builder()
                                .data(buildStreamError(e)).build());
                    }
                    log.warn("stream connect failed (no byte emitted): {}", e.toString());
                    return Flux.error(toGatewayException(e));
                });
        if (OpenAIChatCodec.PROTOCOL.equals(proto)) {
            return stream.concatWith(Flux.just(ServerSentEvent.<String>builder().data("[DONE]").build()));
        }
        return stream;
    }

    /** 跨协议流式 IR 链路 (W6.5). 建连失败抛错供 tryStreamChannels failover；已 emit 则注入 error event. */
    private Flux<ServerSentEvent<String>> streamCrossProtocol(String ingress, String egress, SelectedContext ctx,
                                                              Long logId, long startNano, Long userId,
                                                              String userAgent, String clientIp,
                                                              AtomicInteger upstreamStatus,
                                                              AtomicBoolean emitted,
                                                              RequestSnapshot snapshot) {
        RequestCodec inCodec = codecRegistry.req(ingress);
        RequestCodec outCodec = codecRegistry.req(egress);
        StreamCodec outStream = codecRegistry.stream(egress);
        StreamCodec inStream = codecRegistry.stream(ingress);
        if (inCodec == null || outCodec == null || outStream == null || inStream == null) {
            return Flux.error(new GatewayException(501, "invalid_request_error", "stream_codec_missing",
                    "stream codec not available",
                    "stream codec missing ingress=" + ingress + " egress=" + egress));
        }

        UnifiedChatRequest ir;
        try {
            ir = inCodec.decode(ctx.requestBody());
            ir.setModel(ctx.upstreamModel());
            ir.setStream(true);
        } catch (Exception e) {
            return Flux.error(new GatewayException(400, "invalid_request_error", "decode_failed",
                    "failed to decode request",
                    e.getMessage()));
        }
        String upstreamBody;
        try {
            upstreamBody = outCodec.encode(ir);
        } catch (Exception e) {
            return Flux.error(new GatewayException(500, "internal_error", "encode_failed",
                    "failed to encode request", e.getMessage()));
        }
        String url = ctx.channel().getBaseUrl().replaceAll("/+$", "") + streamPath(egress, ctx.upstreamModel());
        log.debug("stream cross -> {} ingress={} egress={} upstreamModel={} (gateway={})",
                url, ingress, egress, ctx.upstreamModel(), ctx.gatewayModel());

        boolean captureEnabled = snapshot != null;
        StringBuilder debugResponse = captureEnabled ? snapshot.responseBuffer() : null;
        DebugHeaders debugHeaders = captureEnabled ? new DebugHeaders() : null;
        if (snapshot != null) {
            snapshot.upstreamUrl = url;
            snapshot.upstreamBody = upstreamBody;
            snapshot.debugHeaders = debugHeaders;
        }
        Long channelId = ctx.channel().getId();
        WebClient.RequestBodySpec spec = upstreamClient(true).post().uri(url).contentType(MediaType.APPLICATION_JSON);
        spec = applyForwardHeaders(spec, ctx.clientHeaders());
        spec = applyAuth(spec, egress, resolveKeyValue(ctx));
        Flux<ServerSentEvent<String>> upstreamSse = spec
                .header("Accept", MediaType.TEXT_EVENT_STREAM_VALUE)
                .bodyValue(upstreamBody)
                .httpRequest(request -> captureRequestHeaders(debugHeaders, request.getHeaders(), upstreamBody))
                .exchangeToFlux(response -> {
                    upstreamStatus.set(response.statusCode().value());
                    captureResponseHeaders(debugHeaders, response);
                    if (response.statusCode().isError()) {
                        return response.createException().flatMapMany(Flux::error);
                    }
                    return response.bodyToFlux(SSE_TYPE);
                })
                .concatMap(sse -> {
                    if (snapshot != null) {
                        appendDebugSse(debugResponse, sse, snapshot.bodyLimit);
                    }
                    String upstreamError = UpstreamErrorPayload.detectInStreamEvent(sse, objectMapper);
                    if (upstreamError != null) {
                        return Flux.error(upstreamErrorResponse(upstreamError));
                    }
                    emitted.set(true);
                    return Flux.just(sse);
                })
                .doOnError(e -> {
                    if (snapshot != null) {
                        appendDebugError(debugResponse, e, snapshot.bodyLimit);
                    }
                })
                .onErrorResume(e -> {
                    if (emitted.get()) {
                        log.warn("stream interrupted after emit: {}", e.toString());
                        return Flux.just(ServerSentEvent.<String>builder()
                                .data(buildStreamError(e)).build());
                    }
                    log.warn("stream connect failed (no byte emitted): {}", e.toString());
                    return Flux.error(toGatewayException(e));
                });

        AtomicReference<Long> firstByteNano = new AtomicReference<>();
        AtomicReference<UnifiedUsage> usageRef = new AtomicReference<>();
        return outStream.decodeUpstreamStream(upstreamSse)
                .doOnNext(chunk -> {
                    emitted.set(true);
                    long firstByte = System.nanoTime();
                    if (firstByteNano.compareAndSet(null, firstByte)) {
                        recordTtftMetrics(ingress, firstByte - startNano);
                    }
                    if (chunk != null && chunk.getUsage() != null) {
                        usageRef.updateAndGet(current -> mergeUsage(current, chunk.getUsage()));
                    }
                })
                .as(inStream::encodeClientStream)
                .doOnComplete(() -> {
                    int latency = (int) Math.min(latencyMs(startNano), Integer.MAX_VALUE);
                    Integer fbm = firstByteNano.get() != null
                            ? (int) Math.min((firstByteNano.get() - startNano) / 1_000_000, Integer.MAX_VALUE)
                            : null;
                    UsageLog update = ok(logId, latency, fbm, usageRef.get(),
                            ctx.gatewayModel(), ctx.upstreamModel());
                    DebugLogPolicy.attach(update,
                            snapshot != null && snapshot.capturesSuccess()
                                    ? DebugLogPolicy.CaptureMode.FULL : DebugLogPolicy.CaptureMode.NONE,
                            false, () -> buildDebugLog(
                            logId, "POST", url, upstreamBody,
                            debugHeaders.statusOr(200),
                            debugResponse != null ? debugResponse.toString() : null, debugHeaders,
                            snapshot != null ? snapshot.bodyLimit : 0));
                    logService.logComplete(update).subscribe();
                    healthService.recordSuccess(ctx.channel());
                    channelMetrics.recordSuccess(channelId, latency, fbm != null ? fbm : -1);
                    // W13: Key 级成功
                    if (ctx.selectedKey() != null && ctx.selectedKey().getId() != null) {
                        keyService.recordSuccess(ctx.selectedKey());
                    }
                    recordQuotaUsage(userId, usageRef.get());
                });
    }

    private WebClient upstreamClient(boolean streaming) {
        if (streaming && webClientProvider != null) {
            WebClient streamClient = webClientProvider.getStream();
            if (streamClient != null) {
                return streamClient;
            }
        }
        return webClient;
    }
    /** 流式出口 path. Gemini 用 :streamGenerateContent, 其余同 egressPath. */
    private String streamPath(String proto, String model) {
        if (GeminiCodec.PROTOCOL.equals(proto)) {
            return "/v1beta/models/" + model + ":streamGenerateContent?alt=sse";
        }
        return egressPath(proto, model);
    }

    /** nanoTime 差值 -> 毫秒. */
    private long latencyMs(long startNano) {
        return (System.nanoTime() - startNano) / 1_000_000;
    }

    private void beginRouteMetrics() {
        if (requestMetrics != null) {
            requestMetrics.requestStarted();
        }
    }

    private void finishRouteMetrics(String ingressProto, boolean streaming, long startNano, SignalType signal) {
        if (requestMetrics == null) return;
        requestMetrics.recordRoute(ingressProto, streaming,
                System.nanoTime() - startNano, metricsOutcome(signal));
        requestMetrics.requestFinished();
    }

    private void finishUpstreamMetrics(String egressProto, boolean streaming, long startNano, SignalType signal) {
        if (requestMetrics != null) {
            requestMetrics.recordUpstream(egressProto, streaming,
                    System.nanoTime() - startNano, metricsOutcome(signal));
        }
    }

    private void recordTtftMetrics(String ingressProto, long elapsedNanos) {
        if (requestMetrics != null) {
            requestMetrics.recordTtft(ingressProto, elapsedNanos);
        }
    }

    private static String metricsOutcome(SignalType signal) {
        if (signal == SignalType.CANCEL) return "cancel";
        if (signal == SignalType.ON_ERROR) return "error";
        if (signal == SignalType.ON_COMPLETE) return "success";
        return "unknown";
    }

    /** 前置校验: 用户限流 + IP 限流 + Token 配额 + 请求次数配额, 任一不过抛 GatewayException (429). */
    private Mono<Void> checkRateAndQuota(Long userId, String clientIp) {
        return rateLimiter.allow(userId)
                .flatMap(allowed -> allowed
                        ? rateLimiter.allowIp(userId, clientIp)
                        : Mono.error(new GatewayException(429, "invalid_request_error",
                                "rate_limit_exceeded", "rate limit exceeded, retry later")))
                .flatMap(ipAllowed -> ipAllowed
                        ? quotaService.hasQuota(userId)
                        : Mono.error(new GatewayException(429, "invalid_request_error",
                                "ip_rate_limit_exceeded", "IP rate limit exceeded, retry later")))
                .flatMap(within -> within
                        ? quotaService.hasRequestQuota(userId)
                        : Mono.error(new GatewayException(429, "insufficient_quota",
                                "insufficient_quota", "token quota exceeded")))
                .flatMap(within -> within
                        ? Mono.<Void>empty()
                        : Mono.error(new GatewayException(429, "insufficient_quota",
                                "insufficient_quota", "request quota exceeded")));
    }

    /** 计费成功后累加用户已用 token (扣配额). usage 为空或无 token 时跳过. */
    private void recordQuotaUsage(Long userId, UnifiedUsage usage) {
        if (usage != null && usage.getTotalTokens() != null && usage.getTotalTokens() > 0) {
            quotaService.addUsedTokens(userId, usage.getTotalTokens());
        }
    }

    /** 请求计数 +1（fire-and-forget，不计入 token 用量）。 */
    private void recordRequestQuotaUsage(Long userId) {
        quotaService.addUsedRequest(userId);
    }

    /**
     * 客户端断开或等待超时会触发 CANCEL，而不是 error；必须结束处理中日志。
     * <p>
     * 关键：exchangeToMono/Flux 收到响应头时就把 HTTP 码写入 upstreamStatus。
     * 若上游已响应（httpStatus > 0）则记录真实状态码（避免 499 覆盖 502/401/200），
     * 否则记 499（真·客户端在上游响应前取消）。
     */
    private void recordCancellation(Long logId, long startNano, AtomicInteger upstreamStatus, Long channelId,
                                    RequestSnapshot snapshot, boolean emitted) {
        int latency = (int) Math.min(latencyMs(startNano), Integer.MAX_VALUE);
        int httpStatus = upstreamStatus != null ? upstreamStatus.get() : 0;
        String msg;
        int code;
        if (httpStatus > 0) {
            // 上游已返回真实状态码 — 用真实码而非 499
            // 即便上游 200，客户端在 body 中途断开也记 status=0（body 未完整交付）
            code = httpStatus;
            msg = emitted
                    ? "request cancelled by client after emit (upstream " + httpStatus + ")"
                    : "request cancelled by client (upstream " + httpStatus + ")";
            if (channelId != null && healthService.isChannelLevelFailure(httpStatus)) {
                healthService.recordFailure(channelId, httpStatus);
            }
        } else {
            code = 499;
            msg = emitted ? "request cancelled by client after emit" : "request cancelled by client";
        }
        UsageLog update = fail(logId, code, msg, latency);
        attachRequestSnapshot(update, snapshot, code, msg);
        logService.logComplete(update).subscribe();
    }

    /** 取消/失败时附带请求快照到 debug_log；全量 Debug 或命中失败采样时才创建。 */
    private void attachRequestSnapshot(UsageLog update, RequestSnapshot snapshot, int respStatus, String note) {
        if (update == null || snapshot == null) return;
        String respBody = snapshotResponse(snapshot);
        if (respBody == null || respBody.isBlank()) {
            respBody = note;
        }
        String url = snapshot.upstreamUrl != null ? snapshot.upstreamUrl
                : (snapshot.ctx != null ? snapshot.ctx.channel().getBaseUrl() : null);
        String body = snapshot.upstreamBody != null ? snapshot.upstreamBody : snapshot.clientRawBody;
        DebugHeaders headers = snapshot.debugHeaders;
        if (headers == null && snapshot.clientHeaders != null) {
            headers = new DebugHeaders();
            try {
                headers.reqHeaders = headersToJson(snapshot.clientHeaders);
            } catch (Exception ignored) {
                headers.reqHeaders = String.valueOf(snapshot.clientHeaders);
            }
        }
        String capturedRespBody = respBody;
        DebugHeaders capturedHeaders = headers;
        DebugLogPolicy.attach(update, snapshot.captureMode, true, () -> buildDebugLog(
                update.getId(), "POST", url, body, respStatus, capturedRespBody, capturedHeaders,
                snapshot.bodyLimit));
    }

    private static String snapshotResponse(RequestSnapshot snapshot) {
        if (snapshot == null || snapshot.responseBuf == null || snapshot.responseBuf.isEmpty()) {
            return null;
        }
        return snapshot.responseBuf.toString();
    }

    /** 流式请求的可排障快照（取消时仍落盘 req/部分 resp）. */
    private static final class RequestSnapshot {
        final String ingress;
        final String egress;
        final SelectedContext ctx;
        final HttpHeaders clientHeaders;
        final String clientRawBody;
        final DebugLogPolicy.CaptureMode captureMode;
        final int bodyLimit;
        volatile String upstreamUrl;
        volatile String upstreamBody;
        volatile DebugHeaders debugHeaders;
        private final StringBuilder responseBuf = new StringBuilder();

        RequestSnapshot(String ingress, String egress, SelectedContext ctx,
                        HttpHeaders clientHeaders, String clientRawBody,
                        DebugLogPolicy.CaptureMode captureMode, int bodyLimit) {
            this.ingress = ingress;
            this.egress = egress;
            this.ctx = ctx;
            this.clientHeaders = clientHeaders;
            this.clientRawBody = clientRawBody;
            this.captureMode = captureMode;
            this.bodyLimit = bodyLimit;
        }

        StringBuilder responseBuffer() {
            return responseBuf;
        }

        boolean capturesSuccess() {
            return captureMode != null && captureMode.capturesSuccess();
        }
    }

    /** 响应是否含 tool_use (工具调用响应难复用, 不缓存). */
    private boolean hasToolUse(UnifiedChatResponse resp) {
        if (resp.getMessage() == null || resp.getMessage().getContents() == null) {
            return false;
        }
        return resp.getMessage().getContents().stream().anyMatch(c -> "tool_use".equals(c.getType()));
    }

    /** 同协议透传: 仅替换 model, 原样转发上游响应. 错误直接抛给调用方处理（支持 debug 采集 response body）. */
    private Mono<String> proxyNonStreamPassthrough(SelectedContext ctx, DebugHeaders debugHeaders,
                                                    AtomicInteger upstreamStatus,
                                                    DebugExchange debugExchange) {
        String upstreamBody = preparePassthroughBody(ctx, false);
        String proto = ctx.channel().getProtocol();
        String url = ctx.channel().getBaseUrl().replaceAll("/+$", "") + egressPath(proto, ctx.upstreamModel());
        if (debugExchange != null) {
            debugExchange.url = url;
            debugExchange.reqBody = upstreamBody;
        }
        log.debug("passthrough -> {} upstreamModel={} (gateway={}, channelId={})",
                url, ctx.upstreamModel(), ctx.gatewayModel(), ctx.channel().getId());
        WebClient.RequestBodySpec spec = webClient.post().uri(url).contentType(MediaType.APPLICATION_JSON);
        spec = applyForwardHeaders(spec, ctx.clientHeaders());
        spec = applyAuth(spec, proto, resolveKeyValue(ctx));
        return spec.bodyValue(upstreamBody)
                .httpRequest(request -> captureRequestHeaders(debugHeaders, request.getHeaders(), upstreamBody))
                .exchangeToMono(response -> {
                    upstreamStatus.set(response.statusCode().value());
                    captureResponseHeaders(debugHeaders, response);
                    if (response.statusCode().isError()) {
                        return response.createException()
                                .doOnNext(error -> {
                                    if (debugExchange != null) {
                                        debugExchange.respBody = error.getResponseBodyAsString();
                                    }
                                })
                                .flatMap(Mono::error);
                    }
                    return response.bodyToMono(String.class)
                            .doOnNext(body -> {
                                if (debugExchange != null) {
                                    debugExchange.respBody = body;
                                }
                            })
                            .flatMap(this::rejectUpstreamErrorBody);
                });
    }

    /** 跨协议 IR 链路 (W3 O->A): decode -> IR -> encode -> 上游 -> decodeUpstream -> encodeClient. */
    private Mono<String> proxyNonStreamCrossProtocol(String ingress, String egress, SelectedContext ctx,
                                                     Long logId, long startNano, Long userId,
                                                     String userAgent, String clientIp,
                                                     AtomicInteger upstreamStatus,
                                                     DebugLogPolicy.CaptureMode captureMode, DebugHeaders debugHeaders,
                                                     DebugExchange debugExchange) {
        RequestCodec inCodec = codecRegistry.req(ingress);
        RequestCodec outCodec = codecRegistry.req(egress);
        ResponseCodec outResp = codecRegistry.resp(egress);
        ResponseCodec inResp = codecRegistry.resp(ingress);
        if (inCodec == null || outCodec == null || outResp == null || inResp == null) {
            return Mono.error(new GatewayException(500, "internal_error", "codec_missing",
                    "codec not registered: ingress=" + ingress + " egress=" + egress));
        }

        UnifiedChatRequest ir;
        try {
            ir = inCodec.decode(ctx.requestBody());
            ir.setModel(ctx.upstreamModel());
        } catch (Exception e) {
            return Mono.error(new GatewayException(400, "invalid_request_error", "decode_failed",
                    "failed to decode request: " + e.getMessage()));
        }

        // W8: 查 IR 响应缓存 (仅转换链路, 透传/流式不缓存)。
        // 只有 temperature=0 的纯文本、无工具请求才允许缓存；key 含 channelId，
        // 不同上游渠道同请求不共享缓存（P1-3）。
        boolean cacheEligible = responseCache.isEligible(ir);
        String cacheKey = cacheEligible ? cacheKeyBuilder.build(ir, ctx.channel().getId()) : null;
        UnifiedChatResponse cached = cacheEligible ? responseCache.get(cacheKey) : null;
        if (cached != null) {
            log.debug("cache hit, skip upstream: gateway={}", ctx.gatewayModel());
            Object clientObj;
            try {
                clientObj = inResp.encodeClient(cached);
            } catch (Exception e) {
                return Mono.error(new GatewayException(500, "internal_error", "encode_client_failed", e.getMessage()));
            }
            // 缓存命中 — 更新同一条日志（有 usage, latency 极低）
            int latency = (int) Math.min(latencyMs(startNano), Integer.MAX_VALUE);
            logService.logComplete(ok(logId, latency, null, cached.getUsage(), ctx.gatewayModel(), ctx.upstreamModel())).subscribe();
            recordQuotaUsage(userId, cached.getUsage());
            try {
                return Mono.just(objectMapper.writeValueAsString(clientObj));
            } catch (Exception e) {
                return Mono.error(new GatewayException(500, "internal_error", "serialize_failed", e.getMessage()));
            }
        }

        String upstreamBody;
        try {
            upstreamBody = outCodec.encode(ir);
        } catch (Exception e) {
            return Mono.error(new GatewayException(500, "internal_error", "encode_failed", e.getMessage()));
        }
        String url = ctx.channel().getBaseUrl().replaceAll("/+$", "") + egressPath(egress, ctx.upstreamModel());
        if (debugExchange != null) {
            debugExchange.url = url;
            debugExchange.reqBody = upstreamBody;
        }
        log.debug("cross -> {} ingress={} egress={} upstreamModel={} (gateway={})",
                url, ingress, egress, ctx.upstreamModel(), ctx.gatewayModel());

        WebClient.RequestBodySpec spec = webClient.post().uri(url).contentType(MediaType.APPLICATION_JSON);
        spec = applyForwardHeaders(spec, ctx.clientHeaders());
        spec = applyAuth(spec, egress, resolveKeyValue(ctx));
        return spec.bodyValue(upstreamBody)
                .httpRequest(request -> captureRequestHeaders(debugHeaders, request.getHeaders(), upstreamBody))
                .exchangeToMono(response -> {
                    upstreamStatus.set(response.statusCode().value());
                    captureResponseHeaders(debugHeaders, response);
                    if (response.statusCode().isError()) {
                        return response.createException()
                                .doOnNext(error -> {
                                    if (debugExchange != null) {
                                        debugExchange.respBody = error.getResponseBodyAsString();
                                    }
                                })
                                .flatMap(Mono::error);
                    }
                    return response.bodyToMono(String.class)
                            .doOnNext(body -> {
                                if (debugExchange != null) {
                                    debugExchange.respBody = body;
                                }
                            })
                            .flatMap(this::rejectUpstreamErrorBody);
                })
                .map(raw -> {
                    UnifiedChatResponse irResp;
                    try {
                        irResp = outResp.decodeUpstream(raw);
                    } catch (Exception e) {
                        throw new GatewayException(502, "upstream_error", "decode_upstream_failed",
                                "failed to decode upstream response", e.getMessage());
                    }
                    // W8: 存缓存 (不含 tool_use 时, 工具调用响应难复用)
                    if (cacheEligible && !hasToolUse(irResp)) {
                        responseCache.put(cacheKey, irResp);
                    }
                    Object clientObj;
                    try {
                        clientObj = inResp.encodeClient(irResp);
                    } catch (Exception e) {
                        throw new GatewayException(500, "internal_error", "encode_client_failed",
                                "failed to encode client response", e.getMessage());
                    }
                    // 成功日志/配额在此写（含 usage）；熔断/metrics 由 tryNonStreamChannels 统一记，避免 failover 双计
                    int latency = (int) Math.min(latencyMs(startNano), Integer.MAX_VALUE);
                    UsageLog update = ok(logId, latency, null, irResp.getUsage(), ctx.gatewayModel(), ctx.upstreamModel());
                    DebugLogPolicy.attach(update, captureMode, false, () -> buildDebugLog(
                            logId, "POST", url, upstreamBody,
                            debugHeaders.statusOr(200), raw, debugHeaders,
                            DebugLogPolicy.bodyLimitBytes(settingService, captureMode)));
                    logService.logComplete(update).subscribe();
                    recordQuotaUsage(userId, irResp.getUsage());
                    try {
                        return objectMapper.writeValueAsString(clientObj);
                    } catch (Exception e) {
                        throw new GatewayException(500, "internal_error", "serialize_failed", e.getMessage());
                    }
                })
                .onErrorResume(WebClientResponseException.class, e -> {
                    log.warn("upstream error: {} {}", e.getStatusCode().value(), e.getResponseBodyAsString());
                    return Mono.error(toGatewayException(e, null, url));
                })
                .onErrorResume(e -> !(e instanceof GatewayException), e -> {
                    log.error("upstream call failed", e);
                    return Mono.error(toGatewayException(e, null, url));
                });
    }

    /** 出口协议 -> 上游 path. Gemini 的 model 在 path, 需传入. 生图协议禁止走对话出口。 */
    private String egressPath(String proto, String model) {
        if (Channel.PROTOCOL_IMAGE.equalsIgnoreCase(proto)) {
            throw new GatewayException(400, "invalid_request_error", "image_channel_not_chat",
                    "image channel cannot be used for chat completions; use full image endpoint baseUrl");
        }
        return switch (proto) {
            case OpenAIChatCodec.PROTOCOL -> "/v1/chat/completions";
            case OpenAIResponsesCodec.PROTOCOL -> "/v1/responses";
            case AnthropicCodec.PROTOCOL -> "/v1/messages";
            case GeminiCodec.PROTOCOL -> "/v1beta/models/" + model + ":generateContent";
            default -> throw new GatewayException(500, "internal_error", "unsupported_protocol",
                    "unsupported egress protocol: " + proto);
        };
    }

    /** 按出口协议加鉴权头: Anthropic x-api-key+anthropic-version, Gemini x-goog-api-key, 其余 Bearer. */
    private WebClient.RequestBodySpec applyAuth(WebClient.RequestBodySpec spec, String proto, String apiKey) {
        if (AnthropicCodec.PROTOCOL.equals(proto)) {
            return spec.header("Authorization", "Bearer " + apiKey)
                    .header("x-api-key", apiKey)
                    .header("anthropic-version", "2023-06-01");
        }
        if (GeminiCodec.PROTOCOL.equals(proto)) {
            return spec.header("x-goog-api-key", apiKey);
        }
        return spec.header("Authorization", "Bearer " + apiKey);
    }

    /** 转发 SDK 排障元数据；鉴权、Host、Content-Length 等协议头仍由网关重新生成。 */
    private WebClient.RequestBodySpec applyForwardHeaders(WebClient.RequestBodySpec spec, HttpHeaders incoming) {
        if (incoming == null || incoming.isEmpty()) return spec;
        spec.headers(outgoing -> incoming.forEach((name, values) -> {
            String lower = name.toLowerCase();
            if (lower.equals("accept-language") || lower.equals("user-agent")
                    || lower.equals("sec-fetch-mode") || lower.startsWith("x-stainless-")) {
                outgoing.put(name, values);
            }
        }));
        return spec;
    }

    /**
     * 透传用：从请求上下文复制 body 后替换 model；OpenAI 流式请求同时补 usage 选项。
     * 复制的是已解析树，不再对 rawBody 调用 readTree。
     * 同时清洗 tools：丢弃 name 为空的项，并为缺 parameters/input_schema 的 function 补空 object schema，
     * 避免 Codex 等客户端发出的「无参数 namespace tool」触发上游 422 missing field parameters。
     */
    private String preparePassthroughBody(SelectedContext ctx, boolean includeUsage) {
        try {
            ObjectNode body = ctx.requestBody().deepCopy();
            body.put("model", ctx.upstreamModel());
            if (includeUsage && body.path("stream").asBoolean(false)) {
                JsonNode streamOptions = body.path("stream_options");
                ObjectNode options = streamOptions.isObject()
                        ? (ObjectNode) streamOptions
                        : body.putObject("stream_options");
                if (!options.path("include_usage").asBoolean(false)) {
                    options.put("include_usage", true);
                }
            }
            sanitizeToolsInBody(body);
            return objectMapper.writeValueAsString(body);
        } catch (Exception e) {
            throw new GatewayException(400, "invalid_request_error", "invalid_json", "failed to process body");
        }
    }

    /**
     * 清洗透传 body 中的 tools[]：
     * - Chat 形态: {type, function:{name, description, parameters?}}
     * - Responses 形态: {type, name, description, parameters?}
     * - Anthropic 形态: {name, description, input_schema?}（无 type）
     */
    private void sanitizeToolsInBody(ObjectNode body) {
        JsonNode toolsNode = body.get("tools");
        if (toolsNode == null || !toolsNode.isArray() || toolsNode.isEmpty()) {
            return;
        }
        com.fasterxml.jackson.databind.node.ArrayNode cleaned = objectMapper.createArrayNode();
        for (JsonNode t : toolsNode) {
            if (t == null || !t.isObject()) {
                continue;
            }
            ObjectNode tool = (ObjectNode) t.deepCopy();
            JsonNode fn = tool.get("function");
            if (fn != null && fn.isObject()) {
                ObjectNode function = (ObjectNode) fn;
                String name = function.path("name").asText(null);
                if (name == null || name.isBlank()) {
                    continue;
                }
                ensureObjectSchemaField(function, "parameters");
                cleaned.add(tool);
            } else if (tool.has("name")) {
                String name = tool.path("name").asText(null);
                if (name == null || name.isBlank()) {
                    continue;
                }
                // Anthropic 扁平 tool 无 type；Responses 有 type=function
                if (tool.has("type")) {
                    ensureObjectSchemaField(tool, "parameters");
                } else {
                    ensureObjectSchemaField(tool, "input_schema");
                }
                cleaned.add(tool);
            } else {
                cleaned.add(tool);
            }
        }
        body.set("tools", cleaned);
    }

    private void ensureObjectSchemaField(ObjectNode node, String field) {
        if (!node.hasNonNull(field) || node.get(field).isNull()) {
            ObjectNode schema = objectMapper.createObjectNode();
            schema.put("type", "object");
            schema.putObject("properties");
            node.set(field, schema);
        }
    }

    private GatewayException toGatewayException(Throwable e) {
        return toGatewayException(e, null, null);
    }

    /**
     * 上游 HTTP 200 但内容是错误（流内 error 事件 / 错误 body，如 xAI 高负载）：按 502 上游错误处理，
     * 走既有失败链路（fail 日志 + 渠道/Key 熔断计数 + failover），而不是当成成功响应。
     */
    private GatewayException upstreamErrorResponse(String summary) {
        log.warn("upstream returned error payload with 2xx: {}", summary);
        return new GatewayException(502, "upstream_error", "upstream_error_payload",
                ClientSafeErrors.publicUpstream(502), "upstream error payload: " + summary);
    }

    /** 非流式：上游 2xx 但 body 是错误结构时转成失败，供两条非流式链路共用。 */
    private Mono<String> rejectUpstreamErrorBody(String body) {
        String upstreamError = UpstreamErrorPayload.detectInBody(body, objectMapper);
        return upstreamError != null ? Mono.error(upstreamErrorResponse(upstreamError)) : Mono.just(body);
    }

    /**
     * 构造对客户端安全的 GatewayException。
     * requestUrl / channel 仅用于服务端 log，不进入 exception.message。
     */
    private GatewayException toGatewayException(Throwable e, Channel channel, String requestUrl) {
        if (e instanceof GatewayException ge) {
            // 已是网关异常（如流内错误事件）：保留原状态码与 internalDetail，不二次包装成 unreachable
            return ge;
        }
        if (e instanceof WebClientResponseException wce) {
            int upstreamStatus = wce.getStatusCode().value();
            // HTTP 状态可透传（便于 429 退避）；message 仅安全文案
            String internal = ClientSafeErrors.internalUpstream(
                    upstreamStatus, wce.getResponseBodyAsString(), requestUrl, channel);
            log.warn("upstream HTTP error: {}", internal);
            return new GatewayException(upstreamStatus, "upstream_error", "upstream_error",
                    ClientSafeErrors.publicUpstream(upstreamStatus), internal);
        }
        String internal = ClientSafeErrors.internalUnreachable(
                e.getMessage() == null ? "upstream stream failed" : e.getMessage(),
                requestUrl, channel);
        log.warn("upstream unreachable: {}", internal);
        return new GatewayException(502, "upstream_error", "upstream_unreachable",
                ClientSafeErrors.publicUnreachable(), internal);
    }

    /** 流式已向客户端吐出 chunk 后的错误帧：禁止 target / 上游 body。 */
    private String buildStreamError(Throwable e) {
        String message;
        if (e instanceof WebClientResponseException wce) {
            message = ClientSafeErrors.publicUpstream(wce.getStatusCode().value());
        } else if (e instanceof GatewayException ge) {
            message = ClientSafeErrors.sanitizeForClient(ge.getMessage());
        } else {
            message = ClientSafeErrors.publicStreamFailed();
        }
        try {
            return objectMapper.writeValueAsString(Map.of(
                    "error", Map.of(
                            "message", message,
                            "type", "upstream_error",
                            "code", "stream_interrupted")));
        } catch (Exception ex) {
            return "{\"error\":{\"message\":\"stream failed\",\"type\":\"upstream_error\",\"code\":\"stream_interrupted\"}}";
        }
    }

    /**
     * 公共前置: 解析 model -> 列出候选渠道（按优先级+权重排序）. 解析/路由失败抛 GatewayException.
     * 返回有序候选列表（ChatService 失败时按序 failover）.
     */
    private Mono<List<SelectedChannel>> parseModelAndList(ChatRequestContext request, Long userId,
                                                          boolean streaming) {
        if (request.gatewayModel() == null || request.gatewayModel().isBlank()) {
            return Mono.error(new GatewayException(400, "invalid_request_error", "missing_model", "field 'model' is required"));
        }
        return channelService.listCandidates(request.gatewayModel(), userId, streaming);
    }

    /**
     * 判断错误是否可 failover 到下一个渠道（参考 ccLoad classifier）。
     * <ul>
     *   <li>5xx / 网络错误 / 连接失败 → 可 failover</li>
     *   <li>401/403/429/402 → 可 failover（Key/配额问题，换渠道）</li>
     *   <li>其他 4xx（如 400/404/406）→ 客户端错误，不 failover</li>
     *   <li>GatewayException 自身（限流/配额）→ 不 failover</li>
     * </ul>
     */
    private boolean isFailoverable(Throwable e) {
        if (e instanceof GatewayException ge) {
            // 内部 GatewayException 通常已经是转换后的错误，检查 original code
            Integer code = ge.getHttpStatus();
            if (code == null) return true;
            // 客户端错误（4xx 除 401/402/403/429）不 failover
            if (code >= 400 && code < 500
                    && code != 401 && code != 402 && code != 403 && code != 429) {
                return false;
            }
            // 502 上游错误 → 可 failover
            return code >= 500 || code == 401 || code == 402 || code == 403 || code == 429;
        }
        if (e instanceof WebClientResponseException wce) {
            int code = wce.getStatusCode().value();
            if (code >= 400 && code < 500
                    && code != 401 && code != 402 && code != 403 && code != 429) {
                return false;
            }
            return true;
        }
        // 网络错误 / 连接失败 → 可 failover
        return true;
    }

    /** W12: 入口在选定 channel 后调用 KeySelector 选 key, 再构造 SelectedContext. */
    private Mono<SelectedContext> buildCtx(SelectedChannel selected, ChatRequestContext request) {
        if (selected == null) return Mono.empty();
        Optional<ChannelKey> picked = keySelector.selectForChannel(selected.channel().getId(), request.traceId());
        ChannelKey k = picked.orElse(null);
        return Mono.just(toCtx(selected, k, request));
    }

    private SelectedContext toCtx(SelectedChannel selected, ChannelKey selectedKey,
                                  ChatRequestContext request) {
        return new SelectedContext(selected.channel(), selectedKey, selected.upstreamModel(), request);
    }

    /** 兜底取 keyValue: selectedKey 优先, 否则 channel.apiKey (单 key 兼容). */
    private static String resolveKeyValue(SelectedContext ctx) {
        if (ctx.selectedKey() != null && ctx.selectedKey().getKeyValue() != null) {
            return ctx.selectedKey().getKeyValue();
        }
        return ctx.channel().getApiKey();
    }

    /** 提取上游 HTTP 状态码 (用于熔断错误分类). */
    private Integer extractStatus(Throwable e) {
        if (e instanceof WebClientResponseException wce) {
            return wce.getStatusCode().value();
        }
        if (e instanceof GatewayException ge) {
            return ge.getHttpStatus();
        }
        return null; // 连接失败
    }

    /** 构造 debug 日志；请求体和响应体按当前采集模式的 UTF-8 字节上限截断。 */
    private DebugLog buildDebugLog(Long usageLogId, String method, String url,
                                   String reqBody, int respStatus, String respBody,
                                   DebugHeaders headers, int bodyLimit) {
        DebugLog d = new DebugLog();
        d.setUsageLogId(usageLogId);
        d.setReqMethod(method);
        d.setReqUrl(url);
        d.setReqHeaders(headers != null ? headers.reqHeaders : null);
        d.setReqBody(DebugLogPolicy.truncateBody(reqBody, bodyLimit));
        d.setRespStatus(respStatus);
        d.setRespHeaders(headers != null ? headers.respHeaders : null);
        d.setRespBody(DebugLogPolicy.truncateBody(respBody, bodyLimit));
        return d;
    }

    /** 捕获实际 WebClient 请求头，并补充便于排障的 Content-Length；敏感值写库前脱敏。 */
    private void captureRequestHeaders(DebugHeaders target, HttpHeaders headers, String body) {
        if (target == null) return;
        HttpHeaders copy = new HttpHeaders();
        copy.putAll(headers);
        if (copy.getContentLength() < 0 && body != null) {
            copy.setContentLength(body.getBytes(StandardCharsets.UTF_8).length);
        }
        target.reqHeaders = headersToJson(copy);
    }

    /** 捕获上游状态码与响应头。 */
    private void captureResponseHeaders(DebugHeaders target, ClientResponse response) {
        if (target == null) return;
        target.respStatus = response.statusCode().value();
        target.respHeaders = headersToJson(response.headers().asHttpHeaders());
    }

    private String headersToJson(HttpHeaders headers) {
        Map<String, String> values = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        headers.forEach((name, items) -> values.put(name,
                maskHeader(name, String.join(", ", items))));
        try {
            return objectMapper.writeValueAsString(values);
        } catch (Exception e) {
            return values.toString();
        }
    }

    private static String maskHeader(String name, String value) {
        if (name == null || value == null) return value;
        String lower = name.toLowerCase();
        if (!lower.equals("authorization") && !lower.equals("x-api-key")
                && !lower.equals("x-goog-api-key") && !lower.equals("api-key")) {
            return value;
        }
        if (lower.equals("authorization") && value.regionMatches(true, 0, "Bearer ", 0, 7)) {
            return "Bearer " + maskSecret(value.substring(7));
        }
        return maskSecret(value);
    }

    private static String maskSecret(String value) {
        if (value == null || value.isBlank()) return "******";
        String trimmed = value.trim();
        if (trimmed.length() <= 8) return "******";
        int prefix = Math.min(5, trimmed.length() - 4);
        return trimmed.substring(0, prefix) + "******" + trimmed.substring(trimmed.length() - 4);
    }

    /** 将 WebClient 解码后的 SSE 重新拼成可读原文，供流式 debug 日志展示。 */
    private static void appendDebugSse(StringBuilder target, ServerSentEvent<String> sse) {
        appendDebugSse(target, sse, DEBUG_BODY_LIMIT);
    }

    private static void appendDebugSse(StringBuilder target, ServerSentEvent<String> sse, int bodyLimit) {
        if (target == null || sse == null || target.length() >= bodyLimit) return;
        if (sse.id() != null) {
            appendDebugText(target, "id: ", bodyLimit);
            appendDebugText(target, sse.id(), bodyLimit);
            appendDebugText(target, "\n", bodyLimit);
        }
        if (sse.event() != null) {
            appendDebugText(target, "event: ", bodyLimit);
            appendDebugText(target, sse.event(), bodyLimit);
            appendDebugText(target, "\n", bodyLimit);
        }
        if (sse.data() != null) {
            appendDebugText(target, "data: ", bodyLimit);
            appendDebugText(target, sse.data(), bodyLimit);
            appendDebugText(target, "\n", bodyLimit);
        }
        appendDebugText(target, "\n", bodyLimit);
    }

    /** 连接失败时保留上游错误响应 body；无响应 body 时记录错误摘要。 */
    private static void appendDebugError(StringBuilder target, Throwable error, int bodyLimit) {
        if (target == null || error == null || target.length() >= bodyLimit) return;
        if (error instanceof WebClientResponseException wce && !wce.getResponseBodyAsString().isBlank()) {
            appendDebugText(target, wce.getResponseBodyAsString(), bodyLimit);
            return;
        }
        appendDebugText(target, "[stream error] ", bodyLimit);
        // GatewayException 的对外 message 是固定安全文案，排障要看 internalDetail
        appendDebugText(target, error instanceof GatewayException ge ? ge.logMessage() : errSummary(error),
                bodyLimit);
    }

    private static String errorResponseBody(Throwable error) {
        if (error instanceof WebClientResponseException wce
                && !wce.getResponseBodyAsString().isBlank()) {
            return wce.getResponseBodyAsString();
        }
        return errSummary(error);
    }

    private static void appendDebugText(StringBuilder target, String text, int bodyLimit) {
        if (text == null) return;
        int remaining = bodyLimit - target.length();
        if (remaining > 0) {
            target.append(text, 0, Math.min(text.length(), remaining));
        }
    }

    private static final class DebugHeaders {
        private volatile String reqHeaders;
        private volatile String respHeaders;
        private volatile Integer respStatus;

        private int statusOr(int fallback) {
            return respStatus != null ? respStatus : fallback;
        }
    }

    /** 构造一条 "处理中" 种子日志（请求开始时调用，仅含标识字段，不设 latency/tokens/status）. */
    private UsageLog buildUsageLog(Long userId, SelectedContext ctx, String ingress, String egress,
                                  UnifiedUsage usageIgnored, boolean isStreaming, String apiKey,
                                  String userAgent, String clientIp, String logSource,
                                  String rawRequestBody) {
        UsageLog log = new UsageLog();
        log.setUserId(userId);
        log.setChannelId(ctx.channel().getId());
        log.setChannelKeyId(ctx.selectedKey() != null ? ctx.selectedKey().getId() : null);
        log.setIngressProtocol(ingress);
        log.setEgressProtocol(egress);
        log.setGatewayModel(ctx.gatewayModel());
        log.setUpstreamModel(ctx.upstreamModel());
        log.setIsStreaming(isStreaming ? 1 : 0);
        log.setApiKeyHash(sha256Hex(apiKey));
        log.setLogSource(logSource == null || logSource.isBlank() ? "proxy" : logSource);
        log.setCostMultiplier(BigDecimal.ONE);
        log.setUserAgent(userAgent);
        log.setClientIp(clientIp);
        if (rawRequestBody != null && !rawRequestBody.isEmpty()) {
            log.setRequestBody(rawRequestBody.length() <= REQUEST_BODY_MAX_CHARS
                    ? rawRequestBody : rawRequestBody.substring(0, REQUEST_BODY_MAX_CHARS));
            // 粗略估算输入 token：4 chars/token(E)~1.5(ZH) 折中 3.5，成功时真实 usage 覆盖，失败时保留估算
            long estimated = Math.round(rawRequestBody.length() / 3.5);
            log.setPromptTokens(estimated);
            log.setTotalTokens(estimated);
        }
        return log;
    }

    /** 构造完成更新条目 — 成功 (status=1, statusCode=200). usage 可选（透传/流式无 usage）. */
    private static UsageLog ok(Long id, int latencyMs, Integer firstByteMs) {
        return ok(id, latencyMs, firstByteMs, null, null, null);
    }

    private static UsageLog ok(Long id, int latencyMs, Integer firstByteMs, UnifiedUsage usage) {
        return ok(id, latencyMs, firstByteMs, usage, null, null);
    }

    private static UsageLog ok(Long id, int latencyMs, Integer firstByteMs, UnifiedUsage usage, String gatewayModel, String upstreamModel) {
        UsageLog log = new UsageLog();
        log.setId(id);
        log.setStatus(1);
        log.setStatusCode(200);
        log.setMessage("ok");
        log.setLatencyMs(latencyMs);
        log.setFirstByteMs(firstByteMs);
        if (usage != null) {
            log.setPromptTokens(toLong(usage.getPromptTokens()));
            log.setCompletionTokens(toLong(usage.getCompletionTokens()));
            log.setTotalTokens(toLong(usage.getTotalTokens()));
            log.setCacheReadTokens(toLong(usage.getCacheReadTokens()));
            log.setCacheWriteTokens(toLong(usage.getCacheWriteTokens()));
            log.setCost(OfficialModelPricing.calculate(gatewayModel, upstreamModel, log.getPromptTokens(), log.getCompletionTokens(),
                    log.getCacheReadTokens(), log.getCacheWriteTokens()));
        }
        return log;
    }

    private static Long toLong(Integer v) {
        return v == null ? null : v.longValue();
    }

    /** 构造完成更新条目 — 失败 (status=0). */
    private static UsageLog fail(Long id, int statusCode, String message, int latencyMs) {
        UsageLog log = new UsageLog();
        log.setId(id);
        log.setStatus(0);
        log.setStatusCode(statusCode);
        log.setMessage(message);
        log.setLatencyMs(latencyMs);
        return log;
    }

    /** 错误摘要: 类名 + 消息前 200 字符，用于日志 message 字段排障. */
    private static String errSummary(Throwable e) {
        if (e == null) return "";
        String s = e.getClass().getSimpleName() + ": " + Objects.toString(e.getMessage(), "");
        return s.length() > 200 ? s.substring(0, 200) : s;
    }

    /** SHA-256 十六进制 (用于 api_key_hash，不泄露明文 key). */
    private static String sha256Hex(String input) {
        if (input == null || input.isEmpty()) return "";
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            byte[] hash = md.digest(input.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(hash);
        } catch (Exception e) {
            return "";
        }
    }

    /**
     * 从上游原始响应字符串解析 usage（透传路径用 — 不做完整 decode，只摘 usage 节点）.
     * raw 可能是完整 JSON body（非流式），也可能是 SSE 的 data 字段（流式）.
     * 失败/无 usage 节点返回 null。
     */
    private UnifiedUsage parseUsageFromRaw(String raw, String egressProto) {
        if (raw == null || raw.isBlank()) return null;
        try {
            JsonNode root = objectMapper.readTree(raw);
            return extractUsage(root, egressProto);
        } catch (Exception e) {
            return null;
        }
    }

    /**
     * 从流式透传的单个 SSE 事件解析 usage（OpenAI Chat 在末尾 chunk 带 usage，Anthropic 在 message_delta 带 usage）.
     * 匹配到 usage 节点返回 UnifiedUsage，否则 null（中间 delta chunk 无 usage）.
     */
    private UnifiedUsage parseUsageFromStreamSse(ServerSentEvent<String> sse, String egressProto) {
        if (sse == null || sse.data() == null || "[DONE]".equals(sse.data())) return null;
        if (!mayContainStreamUsage(sse.data(), egressProto)) return null;
        try {
            JsonNode root = objectMapper.readTree(sse.data());
            return extractUsage(root, egressProto);
        } catch (Exception e) {
            return null;
        }
    }

    /**
     * 同协议透传只在“可能带 usage”的 SSE 事件上做 JSON 解析，避免普通文本 chunk 每次都走 Jackson。
     */
    private boolean mayContainStreamUsage(String raw, String egressProto) {
        if (raw == null || raw.isBlank()) return false;
        if (GeminiCodec.PROTOCOL.equals(egressProto)) {
            return raw.contains("\"usageMetadata\"") || raw.contains("\"promptTokenCount\"");
        }
        return raw.contains("\"usage\"") || raw.contains("\"prompt_tokens\"")
                || raw.contains("\"input_tokens\"");
    }

    /**
     * 按出口协议从 JsonNode 摘 usage，字段名对齐各 Codec 的 decodeUpstream 实现.
     *   - OpenAI Chat: usage.{prompt_tokens,completion_tokens,total_tokens}
     *   - OpenAI Responses: usage.{input_tokens,output_tokens,total_tokens}
     *   - Anthropic: usage.{input_tokens,output_tokens} (total 自己算)
     *   - Gemini: usageMetadata.{promptTokenCount,candidatesTokenCount,totalTokenCount}
     */
    private UnifiedUsage extractUsage(JsonNode root, String egressProto) {
        if (root == null) return null;
        if (OpenAIResponsesCodec.PROTOCOL.equals(egressProto)) {
            JsonNode u = root.path("usage");
            if (u.isMissingNode() || u.isNull()) {
                // Responses 流式 response.completed 事件里 usage 嵌在 response.usage
                u = root.path("response").path("usage");
            }
            return buildUsage(u, "input_tokens", "output_tokens", "total_tokens",
                    "input_tokens_details", "cached_tokens", null);
        }
        if (AnthropicCodec.PROTOCOL.equals(egressProto)) {
            JsonNode u = root.path("usage");
            if (u.isMissingNode() || u.isNull()) {
                u = root.path("message").path("usage");
            }
            return buildUsage(u, "input_tokens", "output_tokens", null,
                    "cache_read_input_tokens", null, "cache_creation_input_tokens");
        }
        if (GeminiCodec.PROTOCOL.equals(egressProto)) {
            return buildUsage(root.path("usageMetadata"), "promptTokenCount", "candidatesTokenCount", "totalTokenCount",
                    "cachedContentTokenCount", null, null);
        }
        // OpenAI Chat 默认
        return buildUsage(root.path("usage"), "prompt_tokens", "completion_tokens", "total_tokens",
                "prompt_tokens_details", "cached_tokens", null);
    }

    /** 从 usage 节点按字段名提取；totalField 为 null 时 total = prompt + completion（Anthropic）. */
    private UnifiedUsage buildUsage(JsonNode u, String promptField, String completionField, String totalField,
                                    String cacheReadField, String cacheReadChildField, String cacheWriteField) {
        if (u == null || u.isMissingNode() || u.isNull()) return null;
        int p = u.path(promptField).asInt(0);
        int cacheRead = cacheReadChildField == null
                ? u.path(cacheReadField).asInt(0)
                : u.path(cacheReadField).path(cacheReadChildField).asInt(0);
        int cacheWrite = cacheWriteField == null ? 0 : u.path(cacheWriteField).asInt(0);
        int c = u.path(completionField).asInt(0);
        int t = totalField != null ? u.path(totalField).asInt(0) : p + c;
        if (p == 0 && c == 0 && t == 0) return null;
        boolean promptExcludesCache = cacheWriteField != null;
        return UnifiedUsage.builder()
                .promptTokens(promptExcludesCache ? p + cacheRead + cacheWrite : p)
                .completionTokens(c).totalTokens(promptExcludesCache ? p + cacheRead + cacheWrite + c : t)
                .cacheReadTokens(cacheRead).cacheWriteTokens(cacheWrite)
                .build();
    }

    private static UnifiedUsage mergeUsage(UnifiedUsage current, UnifiedUsage next) {
        if (current == null) return next;
        int prompt = next.getPromptTokens() != null && next.getPromptTokens() > 0
                ? next.getPromptTokens() : Objects.requireNonNullElse(current.getPromptTokens(), 0);
        int completion = next.getCompletionTokens() != null && next.getCompletionTokens() > 0
                ? next.getCompletionTokens() : Objects.requireNonNullElse(current.getCompletionTokens(), 0);
        int cacheRead = next.getCacheReadTokens() != null && next.getCacheReadTokens() > 0
                ? next.getCacheReadTokens() : Objects.requireNonNullElse(current.getCacheReadTokens(), 0);
        int cacheWrite = next.getCacheWriteTokens() != null && next.getCacheWriteTokens() > 0
                ? next.getCacheWriteTokens() : Objects.requireNonNullElse(current.getCacheWriteTokens(), 0);
        return UnifiedUsage.builder()
                .promptTokens(prompt)
                .completionTokens(completion)
                .totalTokens(prompt + completion)
                .cacheReadTokens(cacheRead)
                .cacheWriteTokens(cacheWrite)
                .build();
    }

    /** W12: 加 selectedKey (HRW 选出的 key, null=走 channel.apiKey fallback) 与请求解析快照. */
    private record SelectedContext(Channel channel, ChannelKey selectedKey, String upstreamModel,
                                   ChatRequestContext request) {
        String gatewayModel() {
            return request.gatewayModel();
        }

        String rawBody() {
            return request.rawBody();
        }

        ObjectNode requestBody() {
            return request.body();
        }

        HttpHeaders clientHeaders() {
            return request.clientHeaders();
        }

        String traceId() {
            return request.traceId();
        }
    }

    private static final class DebugExchange {
        private volatile String url;
        private volatile String reqBody;
        private volatile String respBody;
    }
}
