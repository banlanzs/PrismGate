package com.banlan.prismgate.core.service;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.http.codec.ServerSentEvent;

/**
 * 上游「HTTP 2xx 但内容是错误」的探测.
 *
 * <p>部分上游用 200 响应承载失败，只看 HTTP 状态码会把这类请求记成成功（status=1 / message=ok），
 * 同时清零渠道与 Key 的熔断计数，让已经故障的渠道继续被选中。典型形态：
 * <pre>
 * // 流式（xAI 高负载）：HTTP 200 + text/event-stream
 * event: error
 * data: {"code":null,"message":"The model is currently at capacity due to high demand...","type":"error"}
 *
 * // 非流式：HTTP 200 + application/json
 * {"error":{"message":"...","type":"server_error"}}
 * </pre>
 *
 * <p>命中条件（任一）：SSE event 名为 {@code error}（xAI / Anthropic）、顶层 {@code type=error}、
 * 顶层 {@code error} 为非空对象或非空文本（OpenAI / Gemini 错误体）。
 */
final class UpstreamErrorPayload {

    private static final int SUMMARY_LIMIT = 200;

    private UpstreamErrorPayload() {
    }

    /**
     * 流式：单个上游 SSE 事件是否为错误事件。
     *
     * @return 错误摘要（写 usage_log / 服务端日志），非错误事件返回 null
     */
    static String detectInStreamEvent(ServerSentEvent<String> sse, ObjectMapper mapper) {
        if (sse == null) return null;
        boolean namedError = "error".equals(sse.event());
        String data = sse.data();
        if (!namedError && !mayCarryError(data)) {
            return null;
        }
        if (data == null || data.isBlank() || "[DONE]".equals(data)) {
            return namedError ? "upstream stream error event" : null;
        }
        String summary = detectInJson(data, mapper);
        if (summary != null) {
            return summary;
        }
        return namedError ? summarize(data) : null;
    }

    /**
     * 非流式：完整响应体是否为错误结构。
     *
     * @return 错误摘要，正常响应返回 null
     */
    static String detectInBody(String body, ObjectMapper mapper) {
        if (!mayCarryError(body)) {
            return null;
        }
        return detectInJson(body, mapper);
    }

    /** 预筛：错误体必然带 "error" 字面量（含 type:"error"），避免每个正常 chunk 都走 Jackson。 */
    private static boolean mayCarryError(String raw) {
        return raw != null && raw.contains("\"error\"");
    }

    private static String detectInJson(String json, ObjectMapper mapper) {
        JsonNode root;
        try {
            root = mapper.readTree(json);
        } catch (Exception e) {
            return null;
        }
        if (root == null || !root.isObject()) {
            return null;
        }
        JsonNode error = root.path("error");
        boolean typedError = "error".equals(root.path("type").asText(""));
        boolean hasErrorPayload = (error.isObject() && !error.isEmpty())
                || (error.isTextual() && !error.asText().isBlank());
        if (!typedError && !hasErrorPayload) {
            return null;
        }
        String message = firstText(error.path("message"), root.path("message"), error);
        return message != null ? summarize(message) : summarize(json);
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
