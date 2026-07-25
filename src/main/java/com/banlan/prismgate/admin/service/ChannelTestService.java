package com.banlan.prismgate.admin.service;

import com.banlan.prismgate.core.codec.CodecRegistry;
import com.banlan.prismgate.core.codec.RequestCodec;
import com.banlan.prismgate.core.codec.impl.anthropic.AnthropicCodec;
import com.banlan.prismgate.core.codec.impl.gemini.GeminiCodec;
import com.banlan.prismgate.core.codec.impl.openai.OpenAIChatCodec;
import com.banlan.prismgate.core.codec.impl.openai.OpenAIResponsesCodec;
import com.banlan.prismgate.core.ir.UnifiedChatRequest;
import com.banlan.prismgate.core.ir.UnifiedContent;
import com.banlan.prismgate.core.ir.UnifiedGenerationConfig;
import com.banlan.prismgate.core.ir.UnifiedMessage;
import com.banlan.prismgate.core.router.ChannelKeyService;
import com.banlan.prismgate.core.service.DebugLogPolicy;
import com.banlan.prismgate.core.service.LogService;
import com.banlan.prismgate.gateway.resilience.SettingService;
import com.banlan.prismgate.infra.entity.Channel;
import com.banlan.prismgate.infra.entity.ChannelKey;
import com.banlan.prismgate.infra.entity.DebugLog;
import com.banlan.prismgate.infra.entity.UsageLog;
import com.banlan.prismgate.infra.mapper.ChannelMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Service;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * 渠道连通性测试 (参考 ccLoad admin_testing.go). 走渠道原生协议 (channel.protocol 作出口),
 * 构造最小 IR -> codec.encode -> 发真实请求到上游, 全程透明: 返回请求 URL/头(脱敏)/体 + 响应状态/头/体 + 耗时.
 * 写入 usage_log（log_source=channel_test）；成功与失败都遵循全局 debug 开关。
 * 不触发熔断/不计配额（纯诊断）。
 * 生图渠道 (protocol/provider=IMAGE): baseUrl 为完整端点，不拼对话 path.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class ChannelTestService {

    private static final String DEFAULT_MESSAGE = "Hi, please reply with a short greeting.";
    private static final String USER_AGENT = "prism-gate/0.0.1-SNAPSHOT";
    private static final String LOG_SOURCE = "channel_test";

    private final ChannelMapper channelMapper;
    private final ChannelKeyService channelKeyService;
    private final CodecRegistry codecRegistry;
    private final WebClient webClient;
    private final LogService logService;
    private final SettingService settingService;

    /**
     * 测试指定渠道能否用 upstreamModel 正常应答.
     * result 字段全透明, 供前端逐段展示请求/响应.
     */
    public Mono<Map<String, Object>> test(Long channelId, String upstreamModel, String message) {
        return Mono.fromCallable(() -> {
                    Channel channel = channelMapper.selectById(channelId);
                    if (channel == null) return null;
                    KeyPick key = resolveTestKey(channelId, channel);
                    return new Object[]{channel, key};
                })
                .subscribeOn(Schedulers.boundedElastic())
                .flatMap(pair -> {
                    if (pair == null) {
                        return Mono.just(fail("渠道不存在: id=" + channelId, null));
                    }
                    Channel channel = (Channel) pair[0];
                    KeyPick key = (KeyPick) pair[1];
                    if (key.value() == null || key.value().isBlank()) {
                        return Mono.just(fail("渠道未配置 API Key", null));
                    }
                    String model = (upstreamModel != null && !upstreamModel.isBlank())
                            ? upstreamModel.trim() : firstModel(channel);
                    if (model == null && !channel.isImageChannel()) {
                        return Mono.just(fail("请指定要测试的上游模型", null));
                    }
                    if (model == null) model = "dall-e-3";
                    String msg = (message != null && !message.isBlank()) ? message.trim() : DEFAULT_MESSAGE;
                    return sendTest(channel, key, model, msg);
                });
    }

    private KeyPick resolveTestKey(Long channelId, Channel channel) {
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

    private Mono<Map<String, Object>> sendTest(Channel channel, KeyPick key, String model, String message) {
        String proto = channel.getProtocol();
        boolean image = channel.isImageChannel();

        String reqBody;
        String url;
        if (image) {
            url = channel.getBaseUrl() == null ? "" : channel.getBaseUrl().trim().replaceAll("/+$", "");
            if (url.isBlank()) {
                return Mono.just(fail("生图渠道未配置 Base URL（请填写完整端点 URL）", null));
            }
            try {
                reqBody = buildImageProbeBody(model, message);
            } catch (Exception e) {
                return Mono.just(fail("构造测试请求失败: " + e.getMessage(), null));
            }
            proto = Channel.PROTOCOL_IMAGE;
        } else {
            RequestCodec codec = codecRegistry.req(proto);
            if (codec == null) {
                return Mono.just(fail("不支持的协议: " + proto, null));
            }
            try {
                reqBody = codec.encode(buildIr(model, message));
            } catch (Exception e) {
                return Mono.just(fail("构造测试请求失败: " + e.getMessage(), null));
            }
            url = channel.getBaseUrl().replaceAll("/+$", "") + egressPath(proto, model);
        }

        Map<String, String> reqHeaders = buildRequestHeaders(proto, key.value());
        String reqHeadersJson;
        try {
            reqHeadersJson = new com.fasterxml.jackson.databind.ObjectMapper().writeValueAsString(reqHeaders);
        } catch (Exception e) {
            reqHeadersJson = String.valueOf(reqHeaders);
        }

        Map<String, Object> base = new LinkedHashMap<>();
        base.put("model", model);
        base.put("protocol", proto);
        base.put("channelId", channel.getId());
        base.put("channelName", channel.getName());
        base.put("requestMethod", "POST");
        base.put("requestUrl", url);
        base.put("requestHeaders", reqHeaders);
        base.put("requestBody", reqBody);

        UsageLog seed = buildSeedLog(channel, key, proto, model);
        String finalUrl = url;
        String finalProto = proto;
        String finalReqBody = reqBody;
        String finalReqHeadersJson = reqHeadersJson;
        return logService.logStart(seed).flatMap(logId -> {
            DebugLogPolicy.CaptureMode captureMode = DebugLogPolicy.mode(settingService,
                    logId == null ? -1L : logId);
            int bodyLimit = DebugLogPolicy.bodyLimitBytes(settingService, captureMode);
            long startNano = System.nanoTime();
            WebClient.RequestBodySpec spec = webClient.post().uri(finalUrl).contentType(MediaType.APPLICATION_JSON);
            spec.header("User-Agent", USER_AGENT);
            applyAuth(spec, finalProto, key.value());
            return spec.bodyValue(finalReqBody)
                    .exchangeToMono(resp -> {
                        Map<String, String> respHeaders = flatten(resp.headers().asHttpHeaders());
                        String respHeadersJson;
                        try {
                            respHeadersJson = new com.fasterxml.jackson.databind.ObjectMapper()
                                    .writeValueAsString(respHeaders);
                        } catch (Exception e) {
                            respHeadersJson = String.valueOf(respHeaders);
                        }
                        String rhJson = respHeadersJson;
                        return resp.bodyToMono(String.class).defaultIfEmpty("")
                                .map(respBody -> {
                                    int status = resp.statusCode().value();
                                    int latency = (int) Math.min(latencyMs(startNano), Integer.MAX_VALUE);
                                    Map<String, Object> r = new LinkedHashMap<>(base);
                                    r.put("success", status >= 200 && status < 300);
                                    r.put("statusCode", status);
                                    r.put("latencyMs", latency);
                                    r.put("responseHeaders", respHeaders);
                                    r.put("responseBody", truncateBody(respBody));
                                    r.put("logId", logId);
                                    if (status < 200 || status >= 300) {
                                        String err = "上游返回错误状态 " + status
                                                + " · " + finalUrl
                                                + (looksLikeHtml(respBody) ? "（HTML 错误页，非 JSON）" : "");
                                        r.put("error", err);
                                        completeFail(logId, status, err, latency, finalUrl, finalReqBody,
                                                finalReqHeadersJson, respBody, rhJson, captureMode, bodyLimit);
                                    } else {
                                        completeOk(logId, latency, status, finalUrl, finalReqBody,
                                                finalReqHeadersJson, respBody, rhJson, captureMode, bodyLimit);
                                    }
                                    return r;
                                });
                    })
                    .onErrorResume(e -> {
                        log.warn("channel test failed: channelId={} model={} url={} err={}",
                                channel.getId(), model, finalUrl, e.toString());
                        int latency = (int) Math.min(latencyMs(startNano), Integer.MAX_VALUE);
                        String err = "网络请求失败: " + e.getMessage() + " · " + finalUrl;
                        completeFail(logId, 502, err, latency, finalUrl, finalReqBody,
                                finalReqHeadersJson, e.getMessage(), null, captureMode, bodyLimit);
                        Map<String, Object> r = new LinkedHashMap<>(base);
                        r.put("success", false);
                        r.put("statusCode", 502);
                        r.put("latencyMs", latency);
                        r.put("error", err);
                        r.put("logId", logId);
                        return Mono.just(r);
                    });
        });
    }

    private UsageLog buildSeedLog(Channel channel, KeyPick key, String proto, String model) {
        UsageLog entry = new UsageLog();
        entry.setUserId(null);
        entry.setChannelId(channel.getId());
        entry.setChannelKeyId(key.id());
        entry.setIngressProtocol(proto);
        entry.setEgressProtocol(proto);
        entry.setGatewayModel(model);
        entry.setUpstreamModel(model);
        entry.setIsStreaming(0);
        entry.setApiKeyHash(sha256Hex(key.value()));
        entry.setLogSource(LOG_SOURCE);
        entry.setCostMultiplier(BigDecimal.ONE);
        entry.setUserAgent(USER_AGENT);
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

    /** 生图连通性探测：对齐 grok2api / OpenAI Images 常用 curl（response_format=url，不强制 size）。 */
    private String buildImageProbeBody(String model, String message) throws Exception {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("model", model);
        body.put("prompt", message != null && !message.isBlank() ? message : "a simple red circle");
        body.put("n", 1);
        body.put("response_format", "url");
        return new com.fasterxml.jackson.databind.ObjectMapper().writeValueAsString(body);
    }

    private static boolean looksLikeHtml(String body) {
        if (body == null) return false;
        String t = body.trim();
        return t.regionMatches(true, 0, "<!DOCTYPE", 0, 9)
                || t.regionMatches(true, 0, "<html", 0, 5);
    }

    private static String truncateBody(String body) {
        if (body == null) return "";
        if (looksLikeHtml(body)) {
            int end = Math.min(body.length(), 280);
            return body.substring(0, end) + (body.length() > end ? "…[html truncated]" : "");
        }
        if (body.length() > 8000) {
            return body.substring(0, 8000) + "…[truncated]";
        }
        return body;
    }

    private UnifiedChatRequest buildIr(String model, String message) {
        return UnifiedChatRequest.builder()
                .model(model)
                .messages(List.of(UnifiedMessage.builder()
                        .role("user")
                        .contents(List.of(UnifiedContent.builder().type("text").text(message).build()))
                        .build()))
                .config(UnifiedGenerationConfig.builder().maxTokens(64).build())
                .stream(false)
                .build();
    }

    private String egressPath(String proto, String model) {
        return switch (proto) {
            case OpenAIChatCodec.PROTOCOL -> "/v1/chat/completions";
            case OpenAIResponsesCodec.PROTOCOL -> "/v1/responses";
            case AnthropicCodec.PROTOCOL -> "/v1/messages";
            case GeminiCodec.PROTOCOL -> "/v1beta/models/" + model + ":generateContent";
            default -> "/v1/chat/completions";
        };
    }

    private void applyAuth(WebClient.RequestBodySpec spec, String proto, String apiKey) {
        if (AnthropicCodec.PROTOCOL.equals(proto)) {
            spec.header("Authorization", "Bearer " + apiKey)
                    .header("x-api-key", apiKey)
                    .header("anthropic-version", "2023-06-01");
        } else if (GeminiCodec.PROTOCOL.equals(proto)) {
            spec.header("x-goog-api-key", apiKey);
        } else {
            spec.header("Authorization", "Bearer " + apiKey);
        }
    }

    private Map<String, String> buildRequestHeaders(String proto, String apiKey) {
        Map<String, String> h = new LinkedHashMap<>();
        h.put("Content-Type", MediaType.APPLICATION_JSON_VALUE);
        h.put("User-Agent", USER_AGENT);
        String masked = maskSecret(apiKey);
        if (AnthropicCodec.PROTOCOL.equals(proto)) {
            h.put("Authorization", "Bearer " + masked);
            h.put("x-api-key", masked);
            h.put("anthropic-version", "2023-06-01");
        } else if (GeminiCodec.PROTOCOL.equals(proto)) {
            h.put("x-goog-api-key", masked);
        } else {
            h.put("Authorization", "Bearer " + masked);
        }
        return h;
    }

    private Map<String, String> flatten(HttpHeaders headers) {
        Map<String, String> out = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        headers.forEach((name, values) -> out.put(name, String.join(", ", values)));
        return out;
    }

    private String firstModel(Channel channel) {
        if (channel.getModels() == null || channel.getModels().isBlank()) return null;
        try {
            com.fasterxml.jackson.databind.JsonNode arr =
                    new com.fasterxml.jackson.databind.ObjectMapper().readTree(channel.getModels());
            if (arr.isArray() && !arr.isEmpty()) return arr.get(0).asText();
        } catch (Exception ignored) {}
        return null;
    }

    private long latencyMs(long startNano) {
        return (System.nanoTime() - startNano) / 1_000_000;
    }

    private Map<String, Object> fail(String error, Integer statusCode) {
        Map<String, Object> r = new LinkedHashMap<>();
        r.put("success", false);
        if (statusCode != null) r.put("statusCode", statusCode);
        r.put("error", error);
        return r;
    }

    private static String maskSecret(String value) {
        if (value == null || value.isBlank()) return "******";
        String trimmed = value.trim();
        if (trimmed.length() <= 8) return "******";
        int prefix = Math.min(5, trimmed.length() - 4);
        return trimmed.substring(0, prefix) + "******" + trimmed.substring(trimmed.length() - 4);
    }

    private record KeyPick(Long id, String value) {}
}
