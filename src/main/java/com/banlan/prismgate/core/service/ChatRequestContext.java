package com.banlan.prismgate.core.service;

import com.banlan.prismgate.gateway.exception.GatewayException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.springframework.http.HttpHeaders;

/**
 * 一次入口请求的解析快照。
 *
 * <p>入口只解析一次 JSON，路由、同协议透传和跨协议 Codec 都复用这里的树节点。
 * body 只读使用；需要改写 model 时由调用方 deepCopy，避免不同 failover 渠道互相污染。</p>
 */
public record ChatRequestContext(
        String rawBody,
        ObjectNode body,
        String gatewayModel,
        boolean streaming,
        String traceId,
        HttpHeaders clientHeaders) {

    public static ChatRequestContext parse(ObjectMapper objectMapper, String rawBody,
                                           HttpHeaders clientHeaders) {
        return parseInternal(objectMapper, rawBody, clientHeaders, null, null);
    }

    /**
     * 供 Gemini path model 使用：仍只读取一次原始 JSON，并在同一棵树上覆盖 model。
     */
    public static ChatRequestContext parse(ObjectMapper objectMapper, String rawBody,
                                           HttpHeaders clientHeaders, String modelOverride,
                                           boolean streaming) {
        return parseInternal(objectMapper, rawBody, clientHeaders, modelOverride, streaming);
    }

    private static ChatRequestContext parseInternal(ObjectMapper objectMapper, String rawBody,
                                                    HttpHeaders clientHeaders, String modelOverride,
                                                    Boolean streamingOverride) {
        if (objectMapper == null || rawBody == null) {
            throw invalidJson();
        }
        final JsonNode parsed;
        try {
            parsed = objectMapper.readTree(rawBody);
        } catch (Exception e) {
            throw invalidJson();
        }
        if (!(parsed instanceof ObjectNode parsedObject)) {
            throw invalidJson();
        }

        ObjectNode body = parsedObject;
        String effectiveRawBody = rawBody;
        if (modelOverride != null && !modelOverride.isBlank()) {
            body = parsedObject.deepCopy();
            body.put("model", modelOverride);
            try {
                effectiveRawBody = objectMapper.writeValueAsString(body);
            } catch (Exception e) {
                throw invalidJson();
            }
        }

        JsonNode modelNode = body.get("model");
        String gatewayModel = modelNode == null || modelNode.isNull() ? null : modelNode.asText();
        boolean streaming = streamingOverride != null
                ? streamingOverride
                : body.path("stream").asBoolean(false);
        HttpHeaders headers = clientHeaders == null ? HttpHeaders.EMPTY : clientHeaders;
        return new ChatRequestContext(effectiveRawBody, body, gatewayModel, streaming,
                extractTraceId(headers), headers);
    }

    private static GatewayException invalidJson() {
        return new GatewayException(400, "invalid_request_error", "invalid_json",
                "malformed request body");
    }

    private static String extractTraceId(HttpHeaders headers) {
        String traceId = headers.getFirst("X-Trace-Id");
        if (traceId == null || traceId.isBlank()) {
            traceId = headers.getFirst("X-Request-Id");
        }
        return traceId == null || traceId.isBlank() ? null : traceId;
    }
}
