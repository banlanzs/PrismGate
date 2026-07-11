package com.banlan.llmgateway.ingress.gemini;

import com.banlan.llmgateway.core.codec.impl.gemini.GeminiCodec;
import com.banlan.llmgateway.gateway.exception.GatewayException;
import com.banlan.llmgateway.gateway.filter.AuthFilter;
import com.banlan.llmgateway.core.service.ChatService;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.swagger.v3.oas.annotations.tags.Tag;
import lombok.RequiredArgsConstructor;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.http.codec.ServerSentEvent;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/**
 * Gemini v1beta 入口 (POST /v1beta/models/{model}:generateContent).
 * W5 起支持: @google/genai SDK 调本网关, 走 IR 转换到任意出口协议 (G->O / 透传 G->G).
 *
 * model 在 path 不在 body: Controller 把 path model 注入 rawBody 的 model 字段,
 * 供 ChatService.parseModelAndSelect 解析. GeminiCodec.decode 不读 model 字段, 无副作用;
 * GeminiCodec.encode (出口) 不塞 model, 上游不收 body model, 安全.
 *
 * 鉴权复用 AuthFilter: Authorization: Bearer <gateway api_key>.
 * 流式 (:streamGenerateContent) 留 W6.
 */
@Tag(name = "Gemini", description = "Gemini v1beta 协议入口 (/v1beta/models/{model}:generateContent)")
@RestController
@RequiredArgsConstructor
public class GeminiController {

    private final ChatService chatService;
    private final ObjectMapper objectMapper;

    @PostMapping(value = "/v1beta/models/{model}:generateContent", produces = MediaType.APPLICATION_JSON_VALUE)
    public Mono<ResponseEntity<String>> generateContent(@PathVariable("model") String model,
                                                        @RequestBody String rawBody,
                                                        ServerWebExchange exchange) {
        String bodyWithModel = injectModel(rawBody, model);
        Long userId = exchange.getAttribute(AuthFilter.USER_ID_ATTR);
        String ua = exchange.getRequest().getHeaders().getFirst("User-Agent");
        String ip = extractClientIp(exchange);
        return chatService.chatNonStream(GeminiCodec.PROTOCOL, bodyWithModel, userId, ua, ip,
                        exchange.getRequest().getHeaders())
                .map(body -> ResponseEntity.ok()
                        .contentType(MediaType.APPLICATION_JSON)
                        .body(body));
    }

    /** 流式入口: POST /v1beta/models/{model}:streamGenerateContent. 客户端带 Accept: text/event-stream. */
    @PostMapping(value = "/v1beta/models/{model}:streamGenerateContent", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<ServerSentEvent<String>> streamGenerateContent(@PathVariable("model") String model,
                                                               @RequestBody String rawBody,
                                                               ServerWebExchange exchange) {
        String bodyWithModel = injectModel(rawBody, model);
        Long userId = exchange.getAttribute(AuthFilter.USER_ID_ATTR);
        String ua = exchange.getRequest().getHeaders().getFirst("User-Agent");
        String ip = extractClientIp(exchange);
        return chatService.chatStream(GeminiCodec.PROTOCOL, bodyWithModel, userId, ua, ip,
                exchange.getRequest().getHeaders());
    }

    /** 把 path model 注入 rawBody 的 model 字段 (若已存在则覆盖). 解析失败抛 400. */
    private String injectModel(String rawBody, String model) {
        try {
            JsonNode root = objectMapper.readTree(rawBody);
            ObjectNode obj = root instanceof ObjectNode ? (ObjectNode) root : objectMapper.createObjectNode();
            obj.put("model", model);
            return objectMapper.writeValueAsString(obj);
        } catch (Exception e) {
            throw new GatewayException(400, "invalid_request_error", "invalid_json", "malformed request body");
        }
    }

    private String extractClientIp(ServerWebExchange exchange) {
        String xff = exchange.getRequest().getHeaders().getFirst("X-Forwarded-For");
        if (xff != null && !xff.isBlank()) {
            return xff.split(",")[0].trim();
        }
        if (exchange.getRequest().getRemoteAddress() != null) {
            return exchange.getRequest().getRemoteAddress().getAddress().getHostAddress();
        }
        return null;
    }
}
