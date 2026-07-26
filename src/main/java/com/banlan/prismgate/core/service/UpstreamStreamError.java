package com.banlan.prismgate.core.service;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.http.codec.ServerSentEvent;

/**
 * 上游「流内错误事件」探测.
 *
 * <p>部分上游在 HTTP 200 + text/event-stream 里用一个 error 事件表达失败，例如 xAI:
 * <pre>
 * event: error
 * data: {"code":null,"message":"The model is currently at capacity due to high demand...","type":"error"}
 * </pre>
 * 只看 HTTP 状态码会把这类请求记成成功（status=1 / message=ok），同时清零渠道与 Key 的熔断计数，
 * 让已经过载的渠道继续被选中。这里在上游 SSE 进入 codec 之前拦下，交给既有失败链路处理。
 *
 * <p>命中条件（任一）：event 名为 {@code error}（xAI / Anthropic）、data 顶层 {@code type=error}、
 * data 顶层 {@code error} 为非空对象或非空文本（OpenAI / Gemini 错误体）。
 */
final class UpstreamStreamError {

    private static final int SUMMARY_LIMIT = 200;

    private UpstreamStreamError() {
    }

    /**
     * @return 错误摘要（写 usage_log / 服务端日志），非错误事件返回 null
     */
    static String detect(ServerSentEvent<String> sse, ObjectMapper mapper) {
        if (sse == null) return null;
        boolean namedError = "error".equals(sse.event());
        String data = sse.data();
        // 预筛：错误体必然带 "error" 字面量（含 type:"error"），避免每个文本 chunk 都走 Jackson
        if (!namedError && (data == null || !data.contains("\"error\""))) {
            return null;
        }
        if (data == null || data.isBlank() || "[DONE]".equals(data)) {
            return namedError ? "upstream stream error event" : null;
        }
        JsonNode root;
        try {
            root = mapper.readTree(data);
        } catch (Exception e) {
            return namedError ? summarize(data) : null;
        }
        if (root == null || !root.isObject()) {
            return namedError ? summarize(data) : null;
        }
        JsonNode error = root.path("error");
        boolean typedError = "error".equals(root.path("type").asText(""));
        boolean hasErrorPayload = (error.isObject() && !error.isEmpty())
                || (error.isTextual() && !error.asText().isBlank());
        if (!namedError && !typedError && !hasErrorPayload) {
            return null;
        }
        String message = firstText(error.path("message"), root.path("message"), error);
        return message != null ? summarize(message) : summarize(data);
    }

    private static String firstText(JsonNode... candidates) {
        for (JsonNode node : candidates) {
            if (node != null && node.isTextual() && !node.asText().isBlank()) {
                return node.asText();
            }
        }
        return null;
    }

    private static String summarize(String raw) {
        String text = raw.trim().replaceAll("\\s+", " ");
        return text.length() > SUMMARY_LIMIT ? text.substring(0, SUMMARY_LIMIT) + "…" : text;
    }
}
