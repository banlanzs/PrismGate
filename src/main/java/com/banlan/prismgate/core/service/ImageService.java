package com.banlan.prismgate.core.service;

import com.banlan.prismgate.admin.dto.SelectedChannel;
import com.banlan.prismgate.core.router.ChannelKeyService;
import com.banlan.prismgate.core.router.ChannelMetricsService;
import com.banlan.prismgate.core.router.KeySelector;
import com.banlan.prismgate.gateway.exception.ClientSafeErrors;
import com.banlan.prismgate.gateway.exception.GatewayException;
import com.banlan.prismgate.gateway.resilience.HealthService;
import com.banlan.prismgate.gateway.resilience.QuotaService;
import com.banlan.prismgate.gateway.resilience.RateLimiter;
import com.banlan.prismgate.gateway.resilience.SettingService;
import com.banlan.prismgate.infra.entity.Channel;
import com.banlan.prismgate.infra.entity.ChannelKey;
import com.banlan.prismgate.infra.entity.DebugLog;
import com.banlan.prismgate.infra.entity.UsageLog;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Service;
import org.springframework.web.reactive.function.client.WebClient;
import org.springframework.web.reactive.function.client.WebClientResponseException;
import reactor.core.publisher.Mono;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * 生图编排：OpenAI Images 兼容入口与测试场共用。
 * IMAGE 渠道 baseUrl 为完整端点，不拼对话 path；请求体透传可选字段，model 替换为上游名。
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class ImageService {

    public static final String PROTOCOL = Channel.PROTOCOL_IMAGE;
    /** usage_log.request_body 截断上限（UTF-8 字符数），生图 prompt 通常很短。 */
    private static final int REQUEST_BODY_MAX_CHARS = 65536;

    private final ChannelService channelService;
    private final WebClient webClient;
    private final ObjectMapper objectMapper;
    private final LogService logService;
    private final HealthService healthService;
    private final SettingService settingService;
    private final RateLimiter rateLimiter;
    private final QuotaService quotaService;
    private final ChannelKeyService keyService;
    private final KeySelector keySelector;
    private final ChannelMetricsService channelMetrics;

    /**
     * 公开入口：按模型选 IMAGE 渠道，支持 failover。
     *
     * @return OpenAI Images 兼容 JSON 字符串 {@code {created,data:[{url|b64_json}]}}
     */
    public Mono<String> generate(String rawBody, Long userId, String userAgent, String clientIp,
                                 HttpHeaders clientHeaders) {
        ImageRequest req;
        try {
            req = ImageRequest.parse(objectMapper, rawBody);
        } catch (GatewayException e) {
            return Mono.error(e);
        }
        return checkRateAndQuota(userId, clientIp).doOnSuccess(v -> recordRequestQuotaUsage(userId))
                .then(channelService.listImageCandidates(req.gatewayModel(), userId))
                .flatMap(candidates -> tryCandidates(candidates, req, userId, userAgent, clientIp,
                        clientHeaders, "proxy", false));
    }

    /**
     * 测试场 / 指定渠道：不 failover。
     *
     * @return 测试场友好结构（含 images 列表与元数据）
     */
    public Mono<Map<String, Object>> generateForChannel(Long channelId, String gatewayModel, String prompt,
                                                        String size, Integer n, String responseFormat,
                                                        String aspectRatio, String resolution,
                                                        Long userId, String userAgent, String clientIp,
                                                        String logSource) {
        if (channelId == null) {
            return Mono.error(new GatewayException(400, "invalid_request_error", "channel_required",
                    "image generation requires channelId"));
        }
        if (prompt == null || prompt.isBlank()) {
            return Mono.error(new GatewayException(400, "invalid_request_error", "prompt_required",
                    "prompt is required"));
        }
        String model = gatewayModel == null ? "" : gatewayModel.trim();
        if (model.isBlank()) {
            return Mono.error(new GatewayException(400, "invalid_request_error", "model_required",
                    "model is required"));
        }
        ImageRequest req = ImageRequest.fromParts(objectMapper, model, prompt.trim(), size, n, responseFormat,
                aspectRatio, resolution);
        String source = logSource == null || logSource.isBlank() ? "playground" : logSource;
        return channelService.selectImageChannel(channelId, model)
                .flatMap(selected -> invokeOne(selected, req, userId, userAgent, clientIp,
                        null, source, true)
                        .map(result -> result.playgroundView()));
    }

    private Mono<String> tryCandidates(List<SelectedChannel> candidates, ImageRequest req, Long userId,
                                       String userAgent, String clientIp, HttpHeaders clientHeaders,
                                       String logSource, boolean playgroundShape) {
        return tryAt(0, candidates, req, userId, userAgent, clientIp, clientHeaders, logSource, playgroundShape)
                .map(r -> playgroundShape ? writeJson(r.playgroundView()) : r.openAiBody());
    }

    private Mono<CallResult> tryAt(int index, List<SelectedChannel> candidates, ImageRequest req,
                                   Long userId, String userAgent, String clientIp,
                                   HttpHeaders clientHeaders, String logSource, boolean playgroundShape) {
        if (index >= candidates.size()) {
            return Mono.error(new GatewayException(502, "upstream_error", "all_channels_failed",
                    ClientSafeErrors.publicAllChannelsFailed()));
        }
        SelectedChannel selected = candidates.get(index);
        return invokeOne(selected, req, userId, userAgent, clientIp, clientHeaders, logSource, playgroundShape)
                .onErrorResume(e -> {
                    if (!isFailoverable(e) || index + 1 >= candidates.size()) {
                        return Mono.error(e);
                    }
                    log.warn("image failover channelId={} -> next: {}",
                            selected.channel().getId(), e.toString());
                    return tryAt(index + 1, candidates, req, userId, userAgent, clientIp,
                            clientHeaders, logSource, playgroundShape);
                });
    }

    private Mono<CallResult> invokeOne(SelectedChannel selected, ImageRequest req, Long userId,
                                       String userAgent, String clientIp, HttpHeaders clientHeaders,
                                       String logSource, boolean playgroundShape) {
        Channel channel = selected.channel();
        String url = normalizeUrl(channel.getBaseUrl());
        if (url.isBlank()) {
            return Mono.error(new GatewayException(400, "invalid_request_error", "base_url_required",
                    "image channel is misconfigured",
                    "baseUrl empty channelId=" + channel.getId()));
        }
        String traceId = extractTraceId(clientHeaders);
        Optional<ChannelKey> picked = keySelector.selectForChannel(channel.getId(), traceId);
        ChannelKey key = picked.orElse(null);
        String apiKey = resolveKeyValue(channel, key);
        if (apiKey == null || apiKey.isBlank()) {
            return Mono.error(new GatewayException(400, "invalid_request_error", "api_key_required",
                    "image channel is misconfigured",
                    "api key empty channelId=" + channel.getId()));
        }

        String upstreamBody;
        try {
            upstreamBody = req.toUpstreamJson(objectMapper, selected.upstreamModel());
        } catch (Exception e) {
            return Mono.error(new GatewayException(500, "internal_error", "serialize_failed", e.getMessage()));
        }

        UsageLog seed = buildSeedLog(userId, channel, key, req.gatewayModel(), selected.upstreamModel(),
                apiKey, userAgent, clientIp, logSource, req.rawBody());

        return logService.logStart(seed).flatMap(logId -> {
            DebugLogPolicy.CaptureMode captureMode = DebugLogPolicy.mode(settingService,
                    logId == null ? -1L : logId);
            int bodyLimit = DebugLogPolicy.bodyLimitBytes(settingService, captureMode);
            long start = System.nanoTime();
            String reqHeadersJson = buildReqHeadersJson(apiKey, upstreamBody);

            log.info("image -> {} channelId={} model={} logId={}",
                    url, channel.getId(), selected.upstreamModel(), logId);

            return webClient.post()
                    .uri(url)
                    .contentType(MediaType.APPLICATION_JSON)
                    .header("Authorization", "Bearer " + apiKey)
                    .header("User-Agent", playgroundShape
                            ? "prism-gate/playground-image"
                            : "prism-gate/images")
                    .bodyValue(upstreamBody)
                    .exchangeToMono(resp -> {
                        String respHeadersJson = flattenHeaders(resp.headers().asHttpHeaders());
                        return resp.bodyToMono(String.class).defaultIfEmpty("")
                                .flatMap(respBody -> {
                                    int status = resp.statusCode().value();
                                    int latency = (int) Math.min(
                                            (System.nanoTime() - start) / 1_000_000L, Integer.MAX_VALUE);
                                    if (status < 200 || status >= 300) {
                                        // 内部详情写 usage_log；对外仅安全文案
                                        String internal = ClientSafeErrors.internalUpstream(
                                                status, respBody, url, channel);
                                        recordFailure(channel, key, status, latency);
                                        completeFail(logId, status, internal, latency, url, upstreamBody,
                                                reqHeadersJson, respBody, respHeadersJson,
                                                captureMode, bodyLimit);
                                        return Mono.error(new GatewayException(mapUpstreamStatus(status),
                                                "upstream_error", "upstream_error",
                                                ClientSafeErrors.publicUpstream(status), internal));
                                    }
                                    CallResult result = buildResult(respBody, selected, url, latency,
                                            req, playgroundShape);
                                    if (result.images().isEmpty() && !playgroundShape) {
                                        String internal = ClientSafeErrors.internalUpstream(
                                                502, "empty image data", url, channel);
                                        recordFailure(channel, key, 502, latency);
                                        completeFail(logId, 502, internal, latency, url, upstreamBody,
                                                reqHeadersJson, respBody, respHeadersJson,
                                                captureMode, bodyLimit);
                                        return Mono.error(new GatewayException(502, "upstream_error",
                                                "empty_image_data", ClientSafeErrors.publicEmptyImage(),
                                                internal));
                                    }
                                    recordSuccess(channel, key, latency);
                                    completeOk(logId, latency, status, url, upstreamBody, reqHeadersJson,
                                            respBody, respHeadersJson, captureMode, bodyLimit);
                                    return Mono.just(result);
                                });
                    })
                    .onErrorResume(e -> {
                        if (e instanceof GatewayException) {
                            return Mono.error(e);
                        }
                        int latency = (int) Math.min(
                                (System.nanoTime() - start) / 1_000_000L, Integer.MAX_VALUE);
                        String internal;
                        String publicMsg;
                        int code = 502;
                        String respBody = null;
                        if (e instanceof WebClientResponseException wce) {
                            code = wce.getStatusCode().value();
                            respBody = wce.getResponseBodyAsString();
                            internal = ClientSafeErrors.internalUpstream(code, respBody, url, channel);
                            publicMsg = ClientSafeErrors.publicUpstream(code);
                        } else {
                            internal = ClientSafeErrors.internalUnreachable(
                                    e.getMessage() == null ? "upstream unreachable" : e.getMessage(),
                                    url, channel);
                            publicMsg = ClientSafeErrors.publicUnreachable();
                        }
                        recordFailure(channel, key, code, latency);
                        completeFail(logId, code, internal, latency, url, upstreamBody, reqHeadersJson,
                                respBody, null, captureMode, bodyLimit);
                        return Mono.error(new GatewayException(mapUpstreamStatus(code), "upstream_error",
                                e instanceof WebClientResponseException ? "upstream_error" : "upstream_unreachable",
                                publicMsg, internal));
                    });
        });
    }

    private void recordSuccess(Channel channel, ChannelKey key, int latency) {
        healthService.recordSuccess(channel);
        if (channel.getId() != null) {
            channelMetrics.recordSuccess(channel.getId(), latency);
        }
        if (key != null) {
            keyService.recordSuccess(key);
        }
    }

    private void recordFailure(Channel channel, ChannelKey key, int httpStatus, int latency) {
        if (channel.getId() != null && healthService.isChannelLevelFailure(httpStatus)) {
            healthService.recordFailure(channel.getId(), httpStatus);
            channelMetrics.recordFailure(channel.getId(), latency, healthService.categorizeError(httpStatus));
        }
        if (key != null && key.getId() != null) {
            keyService.recordFailure(key.getId(), httpStatus);
        }
    }

    private static int mapUpstreamStatus(int upstream) {
        if (upstream == 401 || upstream == 403) return 502;
        if (upstream == 429) return 429;
        if (upstream >= 400 && upstream < 500) return 400;
        return 502;
    }

    private static boolean isFailoverable(Throwable e) {
        if (e instanceof GatewayException ge) {
            int code = ge.getHttpStatus();
            if (code >= 400 && code < 500 && code != 429) return false;
            return code >= 500 || code == 429;
        }
        return true;
    }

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

    /** 请求计数 +1（fire-and-forget）。 */
    private void recordRequestQuotaUsage(Long userId) {
        quotaService.addUsedRequest(userId);
    }

    private UsageLog buildSeedLog(Long userId, Channel channel, ChannelKey key,
                                  String gatewayModel, String upstreamModel, String apiKey,
                                  String userAgent, String clientIp, String logSource,
                                  String rawBody) {
        UsageLog entry = new UsageLog();
        entry.setUserId(userId);
        entry.setChannelId(channel.getId());
        entry.setChannelKeyId(key == null ? null : key.getId());
        entry.setIngressProtocol(PROTOCOL);
        entry.setEgressProtocol(PROTOCOL);
        entry.setGatewayModel(gatewayModel);
        entry.setUpstreamModel(upstreamModel);
        entry.setIsStreaming(0);
        entry.setApiKeyHash(sha256Hex(apiKey));
        entry.setLogSource(logSource == null || logSource.isBlank() ? "proxy" : logSource);
        entry.setCostMultiplier(BigDecimal.ONE);
        entry.setUserAgent(userAgent);
        entry.setClientIp(clientIp);
        if (rawBody != null && !rawBody.isEmpty()) {
            entry.setRequestBody(rawBody.length() <= REQUEST_BODY_MAX_CHARS
                    ? rawBody : rawBody.substring(0, REQUEST_BODY_MAX_CHARS));
            long estimated = Math.round(rawBody.length() / 3.5);
            entry.setPromptTokens(estimated);
            entry.setTotalTokens(estimated);
        }
        return entry;
    }

    private void completeOk(Long logId, int latencyMs, int statusCode,
                            String url, String reqBody, String reqHeaders,
                            String respBody, String respHeaders,
                            DebugLogPolicy.CaptureMode captureMode, int bodyLimit) {
        if (logId == null || logId <= 0) return;
        UsageLog entry = new UsageLog();
        entry.setId(logId);
        entry.setStatus(1);
        entry.setStatusCode(statusCode);
        entry.setMessage("ok");
        entry.setLatencyMs(latencyMs);
        entry.setFirstByteMs(latencyMs);
        DebugLogPolicy.attach(entry, captureMode, false, () -> buildDebugLog(
                logId, url, reqBody, reqHeaders, statusCode, respBody, respHeaders, bodyLimit));
        logService.logComplete(entry).subscribe();
    }

    private void completeFail(Long logId, int statusCode, String message, int latencyMs,
                              String url, String reqBody, String reqHeaders,
                              String respBody, String respHeaders,
                              DebugLogPolicy.CaptureMode captureMode, int bodyLimit) {
        if (logId == null || logId <= 0) return;
        UsageLog entry = new UsageLog();
        entry.setId(logId);
        entry.setStatus(0);
        entry.setStatusCode(statusCode);
        entry.setMessage(message == null ? "failed" : (message.length() > 500 ? message.substring(0, 500) : message));
        entry.setLatencyMs(latencyMs);
        DebugLogPolicy.attach(entry, captureMode, true, () -> buildDebugLog(
                logId, url, reqBody, reqHeaders, statusCode,
                respBody != null ? respBody : message, respHeaders, bodyLimit));
        logService.logComplete(entry).subscribe();
    }

    private DebugLog buildDebugLog(Long usageLogId, String url, String reqBody, String reqHeaders,
                                   int respStatus, String respBody, String respHeaders, int bodyLimit) {
        DebugLog d = new DebugLog();
        d.setUsageLogId(usageLogId);
        d.setReqMethod("POST");
        d.setReqUrl(url);
        d.setReqHeaders(reqHeaders);
        d.setReqBody(DebugLogPolicy.truncateBody(reqBody, bodyLimit));
        d.setRespStatus(respStatus);
        d.setRespHeaders(respHeaders);
        d.setRespBody(DebugLogPolicy.truncateBody(respBody, bodyLimit));
        return d;
    }

    private CallResult buildResult(String respBody, SelectedChannel selected, String url, long latencyMs,
                                   ImageRequest req, boolean playgroundShape) {
        List<Map<String, String>> images = parseImages(respBody);
        String openAiBody = buildOpenAiResponse(respBody, images);
        Map<String, Object> playground = null;
        if (playgroundShape) {
            playground = new LinkedHashMap<>();
            playground.put("success", true);
            playground.put("channelId", selected.channel().getId());
            playground.put("channelName", selected.channel().getName());
            playground.put("model", req.gatewayModel());
            playground.put("upstreamModel", selected.upstreamModel());
            playground.put("requestUrl", url);
            playground.put("latencyMs", latencyMs);
            playground.put("prompt", req.prompt());
            playground.put("images", images);
            if (images.isEmpty()) {
                playground.put("rawBody", truncate(respBody, 2000));
            }
        }
        return new CallResult(openAiBody, playground, images);
    }

    private List<Map<String, String>> parseImages(String respBody) {
        List<Map<String, String>> images = new ArrayList<>();
        if (respBody == null || respBody.isBlank()) return images;
        try {
            JsonNode root = objectMapper.readTree(respBody);
            JsonNode data = root.path("data");
            if (data.isArray()) {
                for (JsonNode item : data) {
                    Map<String, String> img = new LinkedHashMap<>();
                    if (item.hasNonNull("url")) {
                        img.put("url", item.get("url").asText());
                    }
                    if (item.hasNonNull("b64_json")) {
                        img.put("b64_json", item.get("b64_json").asText());
                    }
                    if (item.hasNonNull("revised_prompt")) {
                        img.put("revised_prompt", item.get("revised_prompt").asText());
                    }
                    if (!img.isEmpty()) images.add(img);
                }
            }
        } catch (Exception ignored) {
        }
        return images;
    }

    /** 优先透传上游 JSON；解析失败时用已提取的 images 重建。 */
    private String buildOpenAiResponse(String respBody, List<Map<String, String>> images) {
        if (respBody != null && !respBody.isBlank()) {
            try {
                JsonNode root = objectMapper.readTree(respBody);
                if (root.has("data") && root.path("data").isArray()) {
                    return respBody;
                }
            } catch (Exception ignored) {
            }
        }
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("created", System.currentTimeMillis() / 1000);
        out.put("data", images);
        return writeJson(out);
    }

    private String writeJson(Object value) {
        try {
            return objectMapper.writeValueAsString(value);
        } catch (Exception e) {
            throw new GatewayException(500, "internal_error", "serialize_failed", e.getMessage());
        }
    }

    private String buildReqHeadersJson(String apiKey, String reqBody) {
        Map<String, String> h = new LinkedHashMap<>();
        h.put("Content-Type", MediaType.APPLICATION_JSON_VALUE);
        h.put("User-Agent", "prism-gate/images");
        h.put("Authorization", "Bearer " + maskSecret(apiKey));
        if (reqBody != null) {
            h.put("Content-Length", String.valueOf(reqBody.getBytes(StandardCharsets.UTF_8).length));
        }
        try {
            return objectMapper.writeValueAsString(h);
        } catch (Exception e) {
            return String.valueOf(h);
        }
    }

    private String flattenHeaders(HttpHeaders headers) {
        if (headers == null) return null;
        Map<String, String> out = new LinkedHashMap<>();
        headers.forEach((name, values) -> out.put(name, String.join(", ", values)));
        try {
            return objectMapper.writeValueAsString(out);
        } catch (Exception e) {
            return String.valueOf(out);
        }
    }

    private static String normalizeUrl(String baseUrl) {
        if (baseUrl == null) return "";
        return baseUrl.trim().replaceAll("/+$", "");
    }

    private static String resolveKeyValue(Channel channel, ChannelKey key) {
        if (key != null && key.getKeyValue() != null && !key.getKeyValue().isBlank()) {
            return key.getKeyValue();
        }
        return channel.getApiKey();
    }

    private static String extractTraceId(HttpHeaders headers) {
        if (headers == null) return null;
        String v = headers.getFirst("X-Trace-Id");
        if (v == null || v.isBlank()) v = headers.getFirst("X-Request-Id");
        return v == null || v.isBlank() ? null : v.trim();
    }

    private static String truncate(String s, int max) {
        if (s == null) return "";
        return s.length() <= max ? s : s.substring(0, max) + "…";
    }

    private static String maskSecret(String value) {
        if (value == null || value.isBlank()) return "******";
        String trimmed = value.trim();
        if (trimmed.length() <= 8) return "******";
        int prefix = Math.min(5, trimmed.length() - 4);
        return trimmed.substring(0, prefix) + "******" + trimmed.substring(trimmed.length() - 4);
    }

    private static String sha256Hex(String input) {
        if (input == null || input.isEmpty()) return "";
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            byte[] dig = md.digest(input.getBytes(StandardCharsets.UTF_8));
            StringBuilder sb = new StringBuilder(dig.length * 2);
            for (byte b : dig) sb.append(String.format("%02x", b));
            return sb.toString();
        } catch (Exception e) {
            return "";
        }
    }

    private record CallResult(String openAiBody, Map<String, Object> playgroundView,
                              List<Map<String, String>> images) {}

    /**
     * 生图请求：公开入口透传可选字段；测试场由字段拼装。
     */
    record ImageRequest(String gatewayModel, String prompt, ObjectNode optionalFields, String rawBody) {

        static ImageRequest parse(ObjectMapper mapper, String rawBody) {
            if (rawBody == null || rawBody.isBlank()) {
                throw new GatewayException(400, "invalid_request_error", "invalid_json",
                        "request body is empty");
            }
            final JsonNode root;
            try {
                root = mapper.readTree(rawBody);
            } catch (Exception e) {
                throw new GatewayException(400, "invalid_request_error", "invalid_json",
                        "malformed request body");
            }
            if (!(root instanceof ObjectNode obj)) {
                throw new GatewayException(400, "invalid_request_error", "invalid_json",
                        "malformed request body");
            }
            String model = text(obj, "model");
            if (model == null) {
                throw new GatewayException(400, "invalid_request_error", "model_required",
                        "model is required");
            }
            String prompt = text(obj, "prompt");
            if (prompt == null) {
                throw new GatewayException(400, "invalid_request_error", "prompt_required",
                        "prompt is required");
            }
            ObjectNode optional = obj.deepCopy();
            optional.remove("model");
            optional.remove("prompt");
            // 网关内部字段不转发
            optional.remove("channelId");
            optional.remove("stream");
            return new ImageRequest(model, prompt, optional, rawBody);
        }

        static ImageRequest fromParts(ObjectMapper mapper, String model, String prompt, String size, Integer n,
                                      String responseFormat, String aspectRatio, String resolution) {
            ObjectNode optional = mapper.createObjectNode();
            int nVal = n == null || n < 1 ? 1 : Math.min(n, 10);
            optional.put("n", nVal);
            String format = responseFormat == null || responseFormat.isBlank() ? "url" : responseFormat.trim();
            optional.put("response_format", format);
            if (size != null && !size.isBlank()) optional.put("size", size.trim());
            if (aspectRatio != null && !aspectRatio.isBlank()) optional.put("aspect_ratio", aspectRatio.trim());
            if (resolution != null && !resolution.isBlank()) optional.put("resolution", resolution.trim());
            return new ImageRequest(model, prompt, optional, null); // 测试场无原始客户端请求体
        }

        String toUpstreamJson(ObjectMapper mapper, String upstreamModel) throws Exception {
            ObjectNode body = mapper.createObjectNode();
            body.put("model", upstreamModel);
            body.put("prompt", prompt);
            if (optionalFields != null) {
                optionalFields.fields().forEachRemaining(e -> body.set(e.getKey(), e.getValue()));
            }
            if (!body.has("n")) body.put("n", 1);
            if (!body.has("response_format")) body.put("response_format", "url");
            return mapper.writeValueAsString(body);
        }

        private static String text(JsonNode node, String field) {
            JsonNode v = node == null ? null : node.get(field);
            return v == null || v.isNull() || !v.isTextual() || v.asText().isBlank()
                    ? null : v.asText().trim();
        }
    }
}
