package com.banlan.llmgateway.admin.service;

import com.banlan.llmgateway.core.codec.CodecRegistry;
import com.banlan.llmgateway.core.codec.RequestCodec;
import com.banlan.llmgateway.core.codec.impl.anthropic.AnthropicCodec;
import com.banlan.llmgateway.core.codec.impl.gemini.GeminiCodec;
import com.banlan.llmgateway.core.codec.impl.openai.OpenAIChatCodec;
import com.banlan.llmgateway.core.codec.impl.openai.OpenAIResponsesCodec;
import com.banlan.llmgateway.core.ir.UnifiedChatRequest;
import com.banlan.llmgateway.core.ir.UnifiedContent;
import com.banlan.llmgateway.core.ir.UnifiedGenerationConfig;
import com.banlan.llmgateway.core.ir.UnifiedMessage;
import com.banlan.llmgateway.infra.entity.Channel;
import com.banlan.llmgateway.infra.mapper.ChannelMapper;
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
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class ChannelTestService {

    private static final String DEFAULT_MESSAGE = "Hi, please reply with a short greeting.";
    private static final String USER_AGENT = "llm-gateway/0.0.1-SNAPSHOT";

    private final ChannelMapper channelMapper;
    private final CodecRegistry codecRegistry;
    private final WebClient webClient;

    /**
     * 测试指定渠道能否用 upstreamModel 正常应答.
     * result 字段全透明, 供前端逐段展示请求/响应.
     */
    public Mono<Map<String, Object>> test(Long channelId, String upstreamModel, String message) {
        return Mono.fromCallable(() -> channelMapper.selectById(channelId))
                .subscribeOn(Schedulers.boundedElastic())
                .flatMap(channel -> {
                    if (channel == null) {
                        return Mono.just(fail("渠道不存在: id=" + channelId, null));
                    }
                    if (channel.getApiKey() == null || channel.getApiKey().isBlank()) {
                        return Mono.just(fail("渠道未配置 API Key", null));
                    }
                    String model = (upstreamModel != null && !upstreamModel.isBlank())
                            ? upstreamModel.trim() : firstModel(channel);
                    if (model == null) {
                        return Mono.just(fail("请指定要测试的上游模型", null));
                    }
                    String msg = (message != null && !message.isBlank()) ? message.trim() : DEFAULT_MESSAGE;
                    return sendTest(channel, model, msg);
                });
    }

    private Mono<Map<String, Object>> sendTest(Channel channel, String model, String message) {
        String proto = channel.getProtocol();
        RequestCodec codec = codecRegistry.req(proto);
        if (codec == null) {
            return Mono.just(fail("不支持的协议: " + proto, null));
        }

        String reqBody;
        try {
            reqBody = codec.encode(buildIr(model, message));
        } catch (Exception e) {
            return Mono.just(fail("构造测试请求失败: " + e.getMessage(), null));
        }

        String url = channel.getBaseUrl().replaceAll("/+$", "") + egressPath(proto, model);
        Map<String, String> reqHeaders = buildRequestHeaders(proto, channel.getApiKey());

        Map<String, Object> base = new LinkedHashMap<>();
        base.put("model", model);
        base.put("protocol", proto);
        base.put("requestMethod", "POST");
        base.put("requestUrl", url);
        base.put("requestHeaders", reqHeaders);
        base.put("requestBody", reqBody);

        long startNano = System.nanoTime();
        WebClient.RequestBodySpec spec = webClient.post().uri(url).contentType(MediaType.APPLICATION_JSON);
        spec.header("User-Agent", USER_AGENT);
        applyAuth(spec, proto, channel.getApiKey());
        return spec.bodyValue(reqBody)
                .exchangeToMono(resp -> resp.bodyToMono(String.class).defaultIfEmpty("")
                        .map(respBody -> {
                            int status = resp.statusCode().value();
                            Map<String, Object> r = new LinkedHashMap<>(base);
                            r.put("success", status >= 200 && status < 300);
                            r.put("statusCode", status);
                            r.put("latencyMs", latencyMs(startNano));
                            r.put("responseHeaders", flatten(resp.headers().asHttpHeaders()));
                            r.put("responseBody", respBody);
                            if (status < 200 || status >= 300) {
                                r.put("error", "上游返回错误状态 " + status);
                            }
                            return r;
                        }))
                .onErrorResume(e -> {
                    log.warn("channel test failed: channelId={} model={} err={}", channel.getId(), model, e.toString());
                    Map<String, Object> r = new LinkedHashMap<>(base);
                    r.put("success", false);
                    r.put("latencyMs", latencyMs(startNano));
                    r.put("error", "网络请求失败: " + e.getMessage());
                    return Mono.just(r);
                });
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
