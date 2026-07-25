package com.banlan.prismgate.admin.service;

import com.banlan.prismgate.core.router.ChannelKeyService;
import com.banlan.prismgate.core.service.DebugLogPolicy;
import com.banlan.prismgate.core.service.LogService;
import com.banlan.prismgate.gateway.exception.GatewayException;
import com.banlan.prismgate.gateway.resilience.SettingService;
import com.banlan.prismgate.infra.entity.Channel;
import com.banlan.prismgate.infra.entity.ChannelKey;
import com.banlan.prismgate.infra.entity.DebugLog;
import com.banlan.prismgate.infra.entity.ModelMapping;
import com.banlan.prismgate.infra.entity.UsageLog;
import com.banlan.prismgate.infra.mapper.ChannelMapper;
import com.banlan.prismgate.infra.mapper.ModelMappingMapper;
import com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Service;
import org.springframework.web.reactive.function.client.WebClient;
import org.springframework.web.reactive.function.client.WebClientResponseException;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * 测试场生图：指定 IMAGE 渠道，baseUrl 为完整端点，不拼对话 path，不走 ChatService。
 * 写入 usage_log（log_source=playground）；成功与失败都遵循全局 debug 开关。
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class PlaygroundImageService {

    private static final String LOG_SOURCE = "playground";
    private static final String PROTOCOL = "IMAGE";

    private final ChannelMapper channelMapper;
    private final ModelMappingMapper modelMappingMapper;
    private final ChannelKeyService channelKeyService;
    private final WebClient webClient;
    private final ObjectMapper objectMapper;
    private final LogService logService;
    private final SettingService settingService;

    /**
     * @param channelId      必填，生图渠道 id
     * @param gatewayModel   对外模型名（映射到上游 model）
     * @param prompt         提示词
     * @param size           可选；为空则不发送（grok2api 等不要求 size）
     * @param n              可选，默认 1
     * @param responseFormat 可选，默认 url（与 OpenAI Images / grok2api 一致）
     * @param userAgent      客户端 UA（可空）
     * @param clientIp       客户端 IP（可空）
     */
    public Mono<Map<String, Object>> generate(Long channelId, String gatewayModel, String prompt,
                                              String size, Integer n) {
        return generate(channelId, gatewayModel, prompt, size, n, null, null, null);
    }

    public Mono<Map<String, Object>> generate(Long channelId, String gatewayModel, String prompt,
                                              String size, Integer n, String userAgent, String clientIp) {
        return generate(channelId, gatewayModel, prompt, size, n, null, userAgent, clientIp);
    }

    public Mono<Map<String, Object>> generate(Long channelId, String gatewayModel, String prompt,
                                              String size, Integer n, String responseFormat,
                                              String userAgent, String clientIp) {
        if (channelId == null) {
            return Mono.error(new GatewayException(400, "invalid_request_error", "channel_required",
                    "image generation requires channelId"));
        }
        if (prompt == null || prompt.isBlank()) {
            return Mono.error(new GatewayException(400, "invalid_request_error", "prompt_required",
                    "prompt is required"));
        }
        String modelName = gatewayModel == null ? "" : gatewayModel.trim();
        if (modelName.isBlank()) {
            return Mono.error(new GatewayException(400, "invalid_request_error", "model_required",
                    "model is required"));
        }

        // 默认对齐 grok2api / OpenAI Images 常用 curl：n + response_format=url，不强制 size
        String sizeVal = size == null || size.isBlank() ? null : size.trim();
        int nVal = n == null || n < 1 ? 1 : Math.min(n, 4);
        String formatVal = responseFormat == null || responseFormat.isBlank() ? "url" : responseFormat.trim();
        String promptVal = prompt.trim();

        return Mono.fromCallable(() -> resolve(channelId, modelName))
                .subscribeOn(Schedulers.boundedElastic())
                .flatMap(resolved -> {
                    UsageLog seed = buildSeedLog(resolved, userAgent, clientIp);
                    return logService.logStart(seed)
                            .flatMap(logId -> {
                                DebugLogPolicy.CaptureMode captureMode = DebugLogPolicy.mode(settingService,
                                        logId == null ? -1L : logId);
                                int bodyLimit = DebugLogPolicy.bodyLimitBytes(settingService, captureMode);
                                return callUpstream(resolved, promptVal, sizeVal, nVal, formatVal,
                                        logId, captureMode, bodyLimit);
                            });
                });
    }

    private UsageLog buildSeedLog(Resolved r, String userAgent, String clientIp) {
        UsageLog entry = new UsageLog();
        entry.setUserId(null);
        entry.setChannelId(r.channel().getId());
        entry.setChannelKeyId(r.keyId());
        entry.setIngressProtocol(PROTOCOL);
        entry.setEgressProtocol(PROTOCOL);
        entry.setGatewayModel(r.gatewayModel());
        entry.setUpstreamModel(r.upstreamModel());
        entry.setIsStreaming(0);
        entry.setApiKeyHash(sha256Hex(r.apiKey()));
        entry.setLogSource(LOG_SOURCE);
        entry.setCostMultiplier(BigDecimal.ONE);
        entry.setUserAgent(userAgent);
        entry.setClientIp(clientIp);
        return entry;
    }

    private Resolved resolve(Long channelId, String gatewayModel) {
        Channel channel = channelMapper.selectById(channelId);
        if (channel == null) {
            throw new GatewayException(404, "invalid_request_error", "channel_not_found",
                    "channel not found: " + channelId);
        }
        if (!channel.isImageChannel()) {
            throw new GatewayException(400, "invalid_request_error", "not_image_channel",
                    "channel is not an image provider: " + channelId);
        }
        if (channel.getStatus() == null || (channel.getStatus() != 1 && channel.getStatus() != 2)) {
            throw new GatewayException(400, "invalid_request_error", "channel_disabled",
                    "channel is not available: " + channelId);
        }
        String url = channel.getBaseUrl() == null ? "" : channel.getBaseUrl().trim().replaceAll("/+$", "");
        if (url.isBlank()) {
            throw new GatewayException(400, "invalid_request_error", "base_url_required",
                    "image channel baseUrl is empty");
        }
        KeyPick key = resolveKey(channelId, channel);
        if (key.value() == null || key.value().isBlank()) {
            throw new GatewayException(400, "invalid_request_error", "api_key_required",
                    "channel has no API key");
        }
        String upstreamModel = resolveUpstreamModel(channelId, gatewayModel, channel);
        return new Resolved(channel, url, key.value(), key.id(), upstreamModel, gatewayModel);
    }

    private String resolveUpstreamModel(Long channelId, String gatewayModel, Channel channel) {
        ModelMapping mapping = modelMappingMapper.selectOne(new LambdaQueryWrapper<ModelMapping>()
                .eq(ModelMapping::getChannelId, channelId)
                .eq(ModelMapping::getGatewayModel, gatewayModel)
                .eq(ModelMapping::getEnabled, 1));
        if (mapping != null && mapping.getUpstreamModel() != null && !mapping.getUpstreamModel().isBlank()) {
            return mapping.getUpstreamModel().trim();
        }
        if (channel.getModels() != null && !channel.getModels().isBlank()) {
            try {
                JsonNode arr = objectMapper.readTree(channel.getModels());
                if (arr.isArray()) {
                    for (JsonNode node : arr) {
                        if (gatewayModel.equals(node.asText())) return gatewayModel;
                    }
                }
            } catch (Exception ignored) {
            }
        }
        return gatewayModel;
    }

    private KeyPick resolveKey(Long channelId, Channel channel) {
        List<ChannelKey> enabled = channelKeyService.listEnabled(channelId);
        if (!enabled.isEmpty() && enabled.get(0).getKeyValue() != null) {
            return new KeyPick(enabled.get(0).getId(), enabled.get(0).getKeyValue());
        }
        List<ChannelKey> all = channelKeyService.listByChannel(channelId);
        if (!all.isEmpty() && all.get(0).getKeyValue() != null) {
            return new KeyPick(all.get(0).getId(), all.get(0).getKeyValue());
        }
        return new KeyPick(null, channel.getApiKey());
    }

    private Mono<Map<String, Object>> callUpstream(Resolved r, String prompt, String size, int n,
                                                   String responseFormat, Long logId,
                                                   DebugLogPolicy.CaptureMode captureMode, int bodyLimit) {
        // 与可用 curl 对齐:
        // { "model", "prompt", "n", "response_format": "url" }；size 仅在显式传入时带上
        ObjectNode body = objectMapper.createObjectNode();
        body.put("model", r.upstreamModel());
        body.put("prompt", prompt);
        body.put("n", n);
        if (responseFormat != null && !responseFormat.isBlank()) {
            body.put("response_format", responseFormat);
        }
        if (size != null && !size.isBlank()) {
            body.put("size", size);
        }
        String reqBody;
        try {
            reqBody = objectMapper.writeValueAsString(body);
        } catch (Exception e) {
            completeFail(logId, 500, e.getMessage(), 0,
                    null, null, null, null, null, captureMode, bodyLimit);
            return Mono.error(new GatewayException(500, "internal_error", "serialize_failed", e.getMessage()));
        }

        long start = System.nanoTime();
        String url = r.url();
        log.info("playground image -> {} channelId={} model={} logId={}",
                url, r.channel().getId(), r.upstreamModel(), logId);

        String reqHeadersJson = buildReqHeadersJson(r.apiKey(), reqBody);

        return webClient.post()
                .uri(url)
                .contentType(MediaType.APPLICATION_JSON)
                .header("Authorization", "Bearer " + r.apiKey())
                .header("User-Agent", "prism-gate/playground-image")
                .bodyValue(reqBody)
                .exchangeToMono(resp -> {
                    String respHeadersJson = flattenHeaders(resp.headers().asHttpHeaders());
                    return resp.bodyToMono(String.class).defaultIfEmpty("")
                            .flatMap(respBody -> {
                                int status = resp.statusCode().value();
                                int latency = (int) Math.min((System.nanoTime() - start) / 1_000_000, Integer.MAX_VALUE);
                                if (status < 200 || status >= 300) {
                                    String msg = summarizeError(status, respBody, url, r.channel());
                                    completeFail(logId, status, msg, latency, url, reqBody, reqHeadersJson,
                                            respBody, respHeadersJson, captureMode, bodyLimit);
                                    return Mono.error(new GatewayException(502, "upstream_error", "upstream_error", msg));
                                }
                                Map<String, Object> result = buildSuccess(respBody, r, url, latency, prompt);
                                completeOk(logId, latency, status, url, reqBody, reqHeadersJson,
                                        respBody, respHeadersJson, captureMode, bodyLimit);
                                return Mono.just(result);
                            });
                })
                .onErrorResume(e -> {
                    if (e instanceof GatewayException) {
                        return Mono.error(e);
                    }
                    int latency = (int) Math.min((System.nanoTime() - start) / 1_000_000, Integer.MAX_VALUE);
                    String msg;
                    int code = 502;
                    String respBody = null;
                    if (e instanceof WebClientResponseException wce) {
                        code = wce.getStatusCode().value();
                        respBody = wce.getResponseBodyAsString();
                        msg = summarizeError(code, respBody, url, r.channel());
                    } else {
                        msg = (e.getMessage() == null ? "upstream unreachable" : e.getMessage())
                                + " · " + url + " [channelId=" + r.channel().getId()
                                + ", name=" + r.channel().getName() + "]";
                    }
                    completeFail(logId, code, msg, latency, url, reqBody, reqHeadersJson,
                            respBody, null, captureMode, bodyLimit);
                    return Mono.error(new GatewayException(502, "upstream_error",
                            e instanceof WebClientResponseException ? "upstream_error" : "upstream_unreachable", msg));
                });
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

    private String buildReqHeadersJson(String apiKey, String reqBody) {
        Map<String, String> h = new LinkedHashMap<>();
        h.put("Content-Type", MediaType.APPLICATION_JSON_VALUE);
        h.put("User-Agent", "prism-gate/playground-image");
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

    private String flattenHeaders(org.springframework.http.HttpHeaders headers) {
        if (headers == null) return null;
        Map<String, String> out = new LinkedHashMap<>();
        headers.forEach((name, values) -> out.put(name, String.join(", ", values)));
        try {
            return objectMapper.writeValueAsString(out);
        } catch (Exception e) {
            return String.valueOf(out);
        }
    }

    private static byte[] truncateBody(String body) {
        return DebugLogPolicy.truncateBody(body, DebugLogPolicy.DEFAULT_DEBUG_BODY_LIMIT_BYTES);
    }

    private static String maskSecret(String value) {
        if (value == null || value.isBlank()) return "******";
        String trimmed = value.trim();
        if (trimmed.length() <= 8) return "******";
        int prefix = Math.min(5, trimmed.length() - 4);
        return trimmed.substring(0, prefix) + "******" + trimmed.substring(trimmed.length() - 4);
    }

    private Map<String, Object> buildSuccess(String respBody, Resolved r, String url, long latencyMs,
                                             String prompt) {
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("success", true);
        out.put("channelId", r.channel().getId());
        out.put("channelName", r.channel().getName());
        out.put("model", r.gatewayModel());
        out.put("upstreamModel", r.upstreamModel());
        out.put("requestUrl", url);
        out.put("latencyMs", latencyMs);
        out.put("prompt", prompt);
        List<Map<String, String>> images = new ArrayList<>();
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
        } catch (Exception e) {
            out.put("rawBody", truncate(respBody, 2000));
            out.put("parseError", e.getMessage());
        }
        out.put("images", images);
        if (images.isEmpty()) {
            out.put("rawBody", truncate(respBody, 2000));
        }
        return out;
    }

    private static String summarizeError(int status, String body, String url, Channel channel) {
        StringBuilder sb = new StringBuilder("upstream returned ").append(status)
                .append(" · ").append(url)
                .append(" [channelId=").append(channel.getId())
                .append(", name=").append(channel.getName()).append("]");
        if (body != null && !body.isBlank()) {
            String t = body.trim();
            boolean html = t.regionMatches(true, 0, "<!DOCTYPE", 0, 9)
                    || t.regionMatches(true, 0, "<html", 0, 5);
            if (html) {
                sb.append(" (HTML error page)");
            } else {
                sb.append(": ").append(truncate(t.replaceAll("\\s+", " "), 200));
            }
        }
        return sb.toString();
    }

    private static String truncate(String s, int max) {
        if (s == null) return "";
        return s.length() <= max ? s : s.substring(0, max) + "…";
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

    private record KeyPick(Long id, String value) {}

    private record Resolved(Channel channel, String url, String apiKey, Long keyId,
                            String upstreamModel, String gatewayModel) {}
}
