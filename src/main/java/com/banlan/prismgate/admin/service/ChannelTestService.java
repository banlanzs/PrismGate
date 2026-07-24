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
import com.banlan.prismgate.infra.entity.Channel;
import com.banlan.prismgate.infra.entity.ChannelKey;
import com.banlan.prismgate.infra.mapper.ChannelMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Service;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * 渠道连通性测试 (参考 ccLoad admin_testing.go). 走渠道原生协议 (channel.protocol 作出口),
 * 构造最小 IR -> codec.encode -> 发真实请求到上游, 全程透明: 返回请求 URL/头(脱敏)/体 + 响应状态/头/体 + 耗时.
 * 不落 usage_log/不触发熔断 (纯诊断).
 * 生图渠道 (protocol/provider=IMAGE): baseUrl 为完整端点，不拼对话 path.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class ChannelTestService {

    private static final String DEFAULT_MESSAGE = "Hi, please reply with a short greeting.";
    private static final String USER_AGENT = "prism-gate/0.0.1-SNAPSHOT";

    private final ChannelMapper channelMapper;
    private final ChannelKeyService channelKeyService;
    private final CodecRegistry codecRegistry;
    private final WebClient webClient;

    /**
     * 测试指定渠道能否用 upstreamModel 正常应答.
     * result 字段全透明, 供前端逐段展示请求/响应.
     */
    public Mono<Map<String, Object>> test(Long channelId, String upstreamModel, String message) {
        return Mono.fromCallable(() -> {
                    Channel channel = channelMapper.selectById(channelId);
                    if (channel == null) return null;
                    String key = resolveTestKey(channelId, channel);
                    return new Object[]{channel, key};
                })
                .subscribeOn(Schedulers.boundedElastic())
                .flatMap(pair -> {
                    if (pair == null) {
                        return Mono.just(fail("渠道不存在: id=" + channelId, null));
                    }
                    Channel channel = (Channel) pair[0];
                    String apiKey = (String) pair[1];
                    if (apiKey == null || apiKey.isBlank()) {
                        return Mono.just(fail("渠道未配置 API Key", null));
                    }
                    String model = (upstreamModel != null && !upstreamModel.isBlank())
                            ? upstreamModel.trim() : firstModel(channel);
                    if (model == null && !channel.isImageChannel()) {
                        return Mono.just(fail("请指定要测试的上游模型", null));
                    }
                    if (model == null) model = "dall-e-3";
                    String msg = (message != null && !message.isBlank()) ? message.trim() : DEFAULT_MESSAGE;
                    return sendTest(channel, apiKey, model, msg);
                });
    }

    private String resolveTestKey(Long channelId, Channel channel) {
        List<ChannelKey> enabled = channelKeyService.listEnabled(channelId);
        if (!enabled.isEmpty() && enabled.get(0).getKeyValue() != null) {
            return enabled.get(0).getKeyValue();
        }
        List<ChannelKey> all = channelKeyService.listByChannel(channelId);
        if (!all.isEmpty() && all.get(0).getKeyValue() != null) {
            return all.get(0).getKeyValue();
        }
        return channel.getApiKey();
    }

    private Mono<Map<String, Object>> sendTest(Channel channel, String apiKey, String model, String message) {
        String proto = channel.getProtocol();
        boolean image = channel.isImageChannel();

        String reqBody;
        String url;
        if (image) {
            // 生图：baseUrl 即完整端点，不拼对话 path；最小探测 body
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

        Map<String, String> reqHeaders = buildRequestHeaders(proto, apiKey);

        Map<String, Object> base = new LinkedHashMap<>();
        base.put("model", model);
        base.put("protocol", proto);
        base.put("channelId", channel.getId());
        base.put("channelName", channel.getName());
        base.put("requestMethod", "POST");
        base.put("requestUrl", url);
        base.put("requestHeaders", reqHeaders);
        base.put("requestBody", reqBody);

        long startNano = System.nanoTime();
        WebClient.RequestBodySpec spec = webClient.post().uri(url).contentType(MediaType.APPLICATION_JSON);
        spec.header("User-Agent", USER_AGENT);
        applyAuth(spec, proto, apiKey);
        return spec.bodyValue(reqBody)
                .exchangeToMono(resp -> resp.bodyToMono(String.class).defaultIfEmpty("")
                        .map(respBody -> {
                            int status = resp.statusCode().value();
                            Map<String, Object> r = new LinkedHashMap<>(base);
                            r.put("success", status >= 200 && status < 300);
                            r.put("statusCode", status);
                            r.put("latencyMs", latencyMs(startNano));
                            r.put("responseHeaders", flatten(resp.headers().asHttpHeaders()));
                            r.put("responseBody", truncateBody(respBody));
                            if (status < 200 || status >= 300) {
                                r.put("error", "上游返回错误状态 " + status
                                        + " · " + url
                                        + (looksLikeHtml(respBody) ? "（HTML 错误页，非 JSON）" : ""));
                            }
                            return r;
                        }))
                .onErrorResume(e -> {
                    log.warn("channel test failed: channelId={} model={} url={} err={}",
                            channel.getId(), model, url, e.toString());
                    Map<String, Object> r = new LinkedHashMap<>(base);
                    r.put("success", false);
                    r.put("latencyMs", latencyMs(startNano));
                    r.put("error", "网络请求失败: " + e.getMessage() + " · " + url);
                    return Mono.just(r);
                });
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
            // 避免 Cloudflare HTML 整页刷屏；只留首行提示
            int end = Math.min(body.length(), 280);
            return body.substring(0, end) + (body.length() > end ? "…[html truncated]" : "");
        }
        if (body.length() > 8000) {
            return body.substring(0, 8000) + "…[truncated]";
        }
        return body;
    }

    /** 最小 IR: 一条 user 文本消息 + maxTokens 上限 (Anthropic encode 必填 max_tokens). */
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

    /** 出口协议 -> 上游 path (与 ChatService.egressPath 一致). Gemini 的 model 在 path. */
    private String egressPath(String proto, String model) {
        return switch (proto) {
            case OpenAIChatCodec.PROTOCOL -> "/v1/chat/completions";
            case OpenAIResponsesCodec.PROTOCOL -> "/v1/responses";
            case AnthropicCodec.PROTOCOL -> "/v1/messages";
            case GeminiCodec.PROTOCOL -> "/v1beta/models/" + model + ":generateContent";
            default -> "/v1/chat/completions";
        };
    }

    /** 按出口协议加鉴权头 (与 ChatService.applyAuth 一致). */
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

    /** 展示用请求头 (脱敏 key), 与 applyAuth 实际发送内容一致. */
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
}
