package com.banlan.llmgateway.core.service;

import com.banlan.llmgateway.gateway.resilience.CacheKeyBuilder;
import com.banlan.llmgateway.gateway.resilience.ResponseCache;
import com.banlan.llmgateway.core.codec.CodecRegistry;
import com.banlan.llmgateway.core.codec.RequestCodec;
import com.banlan.llmgateway.core.codec.ResponseCodec;
import com.banlan.llmgateway.core.codec.StreamCodec;
import com.banlan.llmgateway.core.codec.impl.anthropic.AnthropicCodec;
import com.banlan.llmgateway.core.codec.impl.gemini.GeminiCodec;
import com.banlan.llmgateway.core.codec.impl.openai.OpenAIChatCodec;
import com.banlan.llmgateway.core.codec.impl.openai.OpenAIResponsesCodec;
import com.banlan.llmgateway.gateway.exception.GatewayException;
import com.banlan.llmgateway.admin.dto.SelectedChannel;
import com.banlan.llmgateway.infra.entity.Channel;
import com.banlan.llmgateway.gateway.resilience.HealthService;
import com.banlan.llmgateway.core.ir.UnifiedChatRequest;
import com.banlan.llmgateway.gateway.resilience.RateLimiter;
import com.banlan.llmgateway.core.ir.UnifiedChatResponse;
import com.banlan.llmgateway.core.ir.UnifiedStreamChunk;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.http.MediaType;
import org.springframework.http.codec.ServerSentEvent;
import org.springframework.stereotype.Service;
import org.springframework.web.reactive.function.client.WebClient;
import org.springframework.web.reactive.function.client.WebClientResponseException;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;

@Slf4j
@Service
@RequiredArgsConstructor
public class ChatService {

    private final ChannelService channelService;
    private final WebClient webClient;
    private final ObjectMapper objectMapper;
    private final CodecRegistry codecRegistry;
    private final UsageService usageService;
    private final HealthService healthService;
    private final ResponseCache responseCache;
    private final CacheKeyBuilder cacheKeyBuilder;
    private final RateLimiter rateLimiter;

    private static final ParameterizedTypeReference<ServerSentEvent<String>> SSE_TYPE =
            new ParameterizedTypeReference<>() {};

    /**
     * 非流式: ingress == egress 透传 (W2), 否则走 IR 转换链路 (W3 起支持 O->A).
     * IR 链路: decode(rawBody) -> IR -> encode -> 上游 -> decodeUpstream -> IR 响应 -> encodeClient.
     */
    public Mono<String> chatNonStream(String ingressProto, String rawBody, Long userId,
                                      String userAgent, String clientIp) {
        long startNano = System.nanoTime();
        return rateLimiter.allow(userId)
                .flatMap(allowed -> {
                    if (!allowed) {
                        return Mono.error(new GatewayException(429, "invalid_request_error",
                                "rate_limit_exceeded", "rate limit exceeded, retry later"));
                    }
                    return parseModelAndSelect(rawBody)
                            .flatMap(ctx -> {
                                String egress = ctx.channel().getProtocol();
                                if (ingressProto.equals(egress)) {
                                    return proxyNonStreamPassthrough(ctx)
                                            .doOnSuccess(r -> {
                                                usageService.record(userId, ctx.channel().getId(),
                                                        ingressProto, egress, ctx.gatewayModel(), ctx.upstreamModel(),
                                                        null, latencyMs(startNano), true, userAgent, clientIp);
                                                healthService.recordSuccess(ctx.channel().getId());
                                            })
                                            .doOnError(e -> {
                                                usageService.record(userId, ctx.channel().getId(),
                                                        ingressProto, egress, ctx.gatewayModel(), ctx.upstreamModel(),
                                                        null, latencyMs(startNano), false, userAgent, clientIp);
                                                healthService.recordFailure(ctx.channel().getId(), extractStatus(e));
                                            });
                                }
                                return proxyNonStreamCrossProtocol(ingressProto, egress, ctx, userId, startNano, userAgent, clientIp);
                            });
                });
    }

    /**
     * 流式: ingress == egress 透传 (W2), 否则走 IR 流式转换链路 (W6.5 起支持 O<->G stream).
     * IR 链路: decode -> IR -> encode -> 上游 stream -> decodeUpstreamStream -> IR chunks -> encodeClientStream.
     */
    public Flux<ServerSentEvent<String>> chatStream(String ingressProto, String rawBody, Long userId,
                                                     String userAgent, String clientIp) {
        long startNano = System.nanoTime();
        return rateLimiter.allow(userId)
                .flatMapMany(allowed -> {
                    if (!allowed) {
                        return Flux.error(new GatewayException(429, "invalid_request_error",
                                "rate_limit_exceeded", "rate limit exceeded, retry later"));
                    }
                    return parseModelAndSelect(rawBody)
                            .flatMapMany(ctx -> {
                                String egress = ctx.channel().getProtocol();
                                if (ingressProto.equals(egress)) {
                                    return streamPassthrough(ingressProto, ctx)
                                            .doOnComplete(() -> {
                                                usageService.record(userId, ctx.channel().getId(),
                                                        ingressProto, egress, ctx.gatewayModel(), ctx.upstreamModel(),
                                                        null, latencyMs(startNano), true, userAgent, clientIp);
                                                healthService.recordSuccess(ctx.channel().getId());
                                            })
                                            .doOnError(e -> {
                                                usageService.record(userId, ctx.channel().getId(),
                                                        ingressProto, egress, ctx.gatewayModel(), ctx.upstreamModel(),
                                                        null, latencyMs(startNano), false, userAgent, clientIp);
                                                healthService.recordFailure(ctx.channel().getId(), extractStatus(e));
                                            });
                                }
                                return streamCrossProtocol(ingressProto, egress, ctx, userId, startNano, userAgent, clientIp);
                            });
                });
    }

    /** 同协议流式透传 (W2). */
    private Flux<ServerSentEvent<String>> streamPassthrough(String proto, SelectedContext ctx) {
        log.debug("stream passthrough -> {} proto={} upstreamModel={} (gateway={})",
                ctx.channel().getBaseUrl(), proto, ctx.upstreamModel(), ctx.gatewayModel());
        AtomicBoolean emitted = new AtomicBoolean(false);
        String upstreamBody = replaceModel(ctx.rawBody(), ctx.upstreamModel());
        // W10.2: 流式透传用 streamPath (Gemini :streamGenerateContent?alt=sse), 非流式 egressPath 会拿到非 SSE 响应导致 bodyToFlux 0 元素
        String url = ctx.channel().getBaseUrl().replaceAll("/+$", "") + streamPath(proto, ctx.upstreamModel());
        WebClient.RequestBodySpec spec = webClient.post().uri(url).contentType(MediaType.APPLICATION_JSON);
        spec = applyAuth(spec, proto, ctx.channel().getApiKey());
        Flux<ServerSentEvent<String>> stream = spec
                .header("Accept", MediaType.TEXT_EVENT_STREAM_VALUE)
                .bodyValue(upstreamBody)
                .retrieve()
                .bodyToFlux(SSE_TYPE)
                .filter(sse -> !"[DONE]".equals(sse.data()))
                .doOnNext(e -> emitted.set(true))
                .onBackpressureBuffer()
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

    /** 跨协议流式 IR 链路 (W6.5). decode -> encode -> 上游流 -> decodeUpstreamStream -> encodeClientStream. */
    private Flux<ServerSentEvent<String>> streamCrossProtocol(String ingress, String egress, SelectedContext ctx,
                                                              Long userId, long startNano,
                                                              String userAgent, String clientIp) {
        RequestCodec inCodec = codecRegistry.req(ingress);
        RequestCodec outCodec = codecRegistry.req(egress);
        StreamCodec outStream = codecRegistry.stream(egress);
        StreamCodec inStream = codecRegistry.stream(ingress);
        if (inCodec == null || outCodec == null || outStream == null || inStream == null) {
            return Flux.error(new GatewayException(501, "invalid_request_error", "stream_codec_missing",
                    "stream codec not registered: ingress=" + ingress + " egress=" + egress));
        }

        UnifiedChatRequest ir;
        try {
            ir = inCodec.decode(ctx.rawBody());
            ir.setModel(ctx.upstreamModel());
            ir.setStream(true);
        } catch (Exception e) {
            return Flux.error(new GatewayException(400, "invalid_request_error", "decode_failed",
                    "failed to decode request: " + e.getMessage()));
        }
        String upstreamBody;
        try {
            upstreamBody = outCodec.encode(ir);
        } catch (Exception e) {
            return Flux.error(new GatewayException(500, "internal_error", "encode_failed", e.getMessage()));
        }
        String url = ctx.channel().getBaseUrl().replaceAll("/+$", "") + streamPath(egress, ctx.upstreamModel());
        log.debug("stream cross -> {} ingress={} egress={} upstreamModel={} (gateway={})",
                url, ingress, egress, ctx.upstreamModel(), ctx.gatewayModel());

        AtomicBoolean emitted = new AtomicBoolean(false);
        WebClient.RequestBodySpec spec = webClient.post().uri(url).contentType(MediaType.APPLICATION_JSON);
        spec = applyAuth(spec, egress, ctx.channel().getApiKey());
        Flux<ServerSentEvent<String>> upstreamSse = spec
                .header("Accept", MediaType.TEXT_EVENT_STREAM_VALUE)
                .bodyValue(upstreamBody)
                .retrieve()
                .bodyToFlux(SSE_TYPE)
                .doOnNext(e -> emitted.set(true))
                .onErrorResume(e -> {
                    if (emitted.get()) {
                        log.warn("stream interrupted after emit: {}", e.toString());
                        return Flux.just(ServerSentEvent.<String>builder()
                                .data(buildStreamError(e)).build());
                    }
                    log.warn("stream connect failed (no byte emitted): {}", e.toString());
                    return Flux.error(toGatewayException(e));
                });

        // 上游 SSE -> IR chunks -> 客户端 SSE
        return outStream.decodeUpstreamStream(upstreamSse)
                .as(inStream::encodeClientStream)
                .doOnComplete(() -> {
                    usageService.record(userId, ctx.channel().getId(), ingress, egress,
                            ctx.gatewayModel(), ctx.upstreamModel(), null, latencyMs(startNano), true, userAgent, clientIp);
                    healthService.recordSuccess(ctx.channel().getId());
                })
                .doOnError(e -> {
                    usageService.record(userId, ctx.channel().getId(), ingress, egress,
                            ctx.gatewayModel(), ctx.upstreamModel(), null, latencyMs(startNano), false, userAgent, clientIp);
                    healthService.recordFailure(ctx.channel().getId(), extractStatus(e));
                });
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

    /** 响应是否含 tool_use (工具调用响应难复用, 不缓存). */
    private boolean hasToolUse(UnifiedChatResponse resp) {
        if (resp.getMessage() == null || resp.getMessage().getContents() == null) {
            return false;
        }
        return resp.getMessage().getContents().stream().anyMatch(c -> "tool_use".equals(c.getType()));
    }

    /** 同协议透传: 仅替换 model, 原样转发上游响应. */
    private Mono<String> proxyNonStreamPassthrough(SelectedContext ctx) {
        String upstreamBody = replaceModel(ctx.rawBody(), ctx.upstreamModel());
        String proto = ctx.channel().getProtocol();
        String url = ctx.channel().getBaseUrl().replaceAll("/+$", "") + egressPath(proto, ctx.upstreamModel());
        log.debug("passthrough -> {} upstreamModel={} (gateway={}, channelId={})",
                url, ctx.upstreamModel(), ctx.gatewayModel(), ctx.channel().getId());
        WebClient.RequestBodySpec spec = webClient.post().uri(url).contentType(MediaType.APPLICATION_JSON);
        spec = applyAuth(spec, proto, ctx.channel().getApiKey());
        return spec.bodyValue(upstreamBody).retrieve().bodyToMono(String.class)
                .onErrorResume(WebClientResponseException.class, e -> {
                    log.warn("upstream error: {} {}", e.getStatusCode().value(), e.getResponseBodyAsString());
                    return Mono.error(new GatewayException(502, "upstream_error", "upstream_error",
                            "upstream returned " + e.getStatusCode().value()));
                })
                .onErrorResume(e -> !(e instanceof GatewayException), e -> {
                    log.error("upstream call failed", e);
                    return Mono.error(new GatewayException(502, "upstream_error", "upstream_unreachable", e.getMessage()));
                });
    }

    /** 跨协议 IR 链路 (W3 O->A): decode -> IR -> encode -> 上游 -> decodeUpstream -> encodeClient. */
    private Mono<String> proxyNonStreamCrossProtocol(String ingress, String egress, SelectedContext ctx,
                                                     Long userId, long startNano,
                                                     String userAgent, String clientIp) {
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
            ir = inCodec.decode(ctx.rawBody());
            ir.setModel(ctx.upstreamModel());
        } catch (Exception e) {
            return Mono.error(new GatewayException(400, "invalid_request_error", "decode_failed",
                    "failed to decode request: " + e.getMessage()));
        }

        // W8: 查 IR 响应缓存 (仅转换链路, 透传/流式不缓存)
        String cacheKey = cacheKeyBuilder.build(ir);
        UnifiedChatResponse cached = responseCache.get(cacheKey);
        if (cached != null) {
            log.debug("cache hit, skip upstream: gateway={}", ctx.gatewayModel());
            Object clientObj;
            try {
                clientObj = inResp.encodeClient(cached);
            } catch (Exception e) {
                return Mono.error(new GatewayException(500, "internal_error", "encode_client_failed", e.getMessage()));
            }
            // 缓存命中也记用量 (usage 来自缓存, 但 latency 极低)
            usageService.record(userId, ctx.channel().getId(), ingress, egress,
                    ctx.gatewayModel(), ctx.upstreamModel(),
                    cached.getUsage(), latencyMs(startNano), true, userAgent, clientIp);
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
        log.debug("cross -> {} ingress={} egress={} upstreamModel={} (gateway={})",
                url, ingress, egress, ctx.upstreamModel(), ctx.gatewayModel());

        WebClient.RequestBodySpec spec = webClient.post().uri(url).contentType(MediaType.APPLICATION_JSON);
        spec = applyAuth(spec, egress, ctx.channel().getApiKey());
        return spec.bodyValue(upstreamBody).retrieve().bodyToMono(String.class)
                .map(raw -> {
                    UnifiedChatResponse irResp;
                    try {
                        irResp = outResp.decodeUpstream(raw);
                    } catch (Exception e) {
                        throw new GatewayException(502, "upstream_error", "decode_upstream_failed", e.getMessage());
                    }
                    // W8: 存缓存 (不含 tool_use 时, 工具调用响应难复用)
                    if (!hasToolUse(irResp)) {
                        responseCache.put(cacheKey, irResp);
                    }
                    Object clientObj;
                    try {
                        clientObj = inResp.encodeClient(irResp);
                    } catch (Exception e) {
                        throw new GatewayException(500, "internal_error", "encode_client_failed", e.getMessage());
                    }
                    // W7: 异步记录用量 (转换链路有 usage, fire-and-forget 不阻塞)
                    usageService.record(userId, ctx.channel().getId(), ingress, egress,
                            ctx.gatewayModel(), ctx.upstreamModel(),
                            irResp.getUsage(), latencyMs(startNano), true, userAgent, clientIp);
                    healthService.recordSuccess(ctx.channel().getId());
                    try {
                        return objectMapper.writeValueAsString(clientObj);
                    } catch (Exception e) {
                        throw new GatewayException(500, "internal_error", "serialize_failed", e.getMessage());
                    }
                })
                .onErrorResume(WebClientResponseException.class, e -> {
                    log.warn("upstream error: {} {}", e.getStatusCode().value(), e.getResponseBodyAsString());
                    usageService.record(userId, ctx.channel().getId(), ingress, egress,
                            ctx.gatewayModel(), ctx.upstreamModel(), null, latencyMs(startNano), false, userAgent, clientIp);
                    healthService.recordFailure(ctx.channel().getId(), e.getStatusCode().value());
                    return Mono.error(new GatewayException(502, "upstream_error", "upstream_error",
                            "upstream returned " + e.getStatusCode().value()));
                })
                .onErrorResume(e -> !(e instanceof GatewayException), e -> {
                    log.error("upstream call failed", e);
                    usageService.record(userId, ctx.channel().getId(), ingress, egress,
                            ctx.gatewayModel(), ctx.upstreamModel(), null, latencyMs(startNano), false, userAgent, clientIp);
                    healthService.recordFailure(ctx.channel().getId(), extractStatus(e));
                    return Mono.error(new GatewayException(502, "upstream_error", "upstream_unreachable", e.getMessage()));
                });
    }

    /** 出口协议 -> 上游 path. Gemini 的 model 在 path, 需传入. */
    private String egressPath(String proto, String model) {
        return switch (proto) {
            case OpenAIChatCodec.PROTOCOL -> "/chat/completions";
            case OpenAIResponsesCodec.PROTOCOL -> "/responses";
            case AnthropicCodec.PROTOCOL -> "/v1/messages";
            case GeminiCodec.PROTOCOL -> "/v1beta/models/" + model + ":generateContent";
            default -> throw new GatewayException(500, "internal_error", "unsupported_protocol",
                    "unsupported egress protocol: " + proto);
        };
    }

    /** 按出口协议加鉴权头: Anthropic x-api-key+anthropic-version, Gemini x-goog-api-key, 其余 Bearer. */
    private WebClient.RequestBodySpec applyAuth(WebClient.RequestBodySpec spec, String proto, String apiKey) {
        if (AnthropicCodec.PROTOCOL.equals(proto)) {
            return spec.header("x-api-key", apiKey).header("anthropic-version", "2023-06-01");
        }
        if (GeminiCodec.PROTOCOL.equals(proto)) {
            return spec.header("x-goog-api-key", apiKey);
        }
        return spec.header("Authorization", "Bearer " + apiKey);
    }

    /** 透传用: 替换 rawBody 的 model 为 upstreamModel, 其余原样. */
    private String replaceModel(String rawBody, String upstreamModel) {
        try {
            ObjectNode body = (ObjectNode) objectMapper.readTree(rawBody);
            body.put("model", upstreamModel);
            return objectMapper.writeValueAsString(body);
        } catch (Exception e) {
            throw new GatewayException(400, "invalid_request_error", "invalid_json", "failed to process body");
        }
    }

    private GatewayException toGatewayException(Throwable e) {
        if (e instanceof WebClientResponseException wce) {
            return new GatewayException(502, "upstream_error", "upstream_error",
                    "upstream returned " + wce.getStatusCode().value());
        }
        return new GatewayException(502, "upstream_error", "upstream_unreachable",
                e.getMessage() == null ? "upstream stream failed" : e.getMessage());
    }

    private String buildStreamError(Throwable e) {
        String message;
        if (e instanceof WebClientResponseException wce) {
            message = "upstream returned " + wce.getStatusCode().value();
        } else {
            message = e.getMessage() == null ? "upstream stream failed" : e.getMessage();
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
     * 公共前置: 解析 model -> 选渠道. 解析/路由失败抛 GatewayException.
     * 返回 SelectedContext (含 rawBody, 透传/IR 各自构造 upstreamBody).
     */
    private Mono<SelectedContext> parseModelAndSelect(String rawBody) {
        JsonNode root;
        try {
            root = objectMapper.readTree(rawBody);
        } catch (Exception e) {
            return Mono.error(new GatewayException(400, "invalid_request_error", "invalid_json", "malformed request body"));
        }
        JsonNode modelNode = root.get("model");
        if (modelNode == null || modelNode.isNull()) {
            return Mono.error(new GatewayException(400, "invalid_request_error", "missing_model", "field 'model' is required"));
        }
        String gatewayModel = modelNode.asText();
        return channelService.selectByModel(gatewayModel)
                .map(selected -> new SelectedContext(selected.channel(), selected.upstreamModel(), gatewayModel, rawBody));
    }

    /** 提取上游 HTTP 状态码 (用于熔断错误分类). */
    private Integer extractStatus(Throwable e) {
        if (e instanceof WebClientResponseException wce) {
            return wce.getStatusCode().value();
        }
        return null; // 连接失败
    }

    private record SelectedContext(Channel channel, String upstreamModel, String gatewayModel, String rawBody) {}
}
