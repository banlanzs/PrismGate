package com.banlan.llmgateway.admin.controller;

import com.banlan.llmgateway.core.service.ChatService;
import com.banlan.llmgateway.gateway.exception.GatewayException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.http.codec.ServerSentEvent;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.util.List;

/**
 * 控制台测试场：将页面状态转换为 OpenAI Chat 请求，复用网关主链路。
 */
@RestController
@RequestMapping("/api/playground")
public class PlaygroundController {

    private static final String PROTOCOL = "OPENAI_CHAT";
    /** 请求日志 log_source；前端「用户」列展示为「测试场」。 */
    private static final String LOG_SOURCE = "playground";
    private final PlaygroundGateway playgroundGateway;
    private final ObjectMapper objectMapper;

    @org.springframework.beans.factory.annotation.Autowired
    public PlaygroundController(ChatService chatService, ObjectMapper objectMapper) {
        this(new PlaygroundGateway() {
            @Override
            public Mono<String> chat(String rawBody, Long channelId, HttpHeaders headers,
                                     String userAgent, String clientIp) {
                return channelId == null
                        ? chatService.chatNonStream(PROTOCOL, rawBody, null, userAgent, clientIp, headers, LOG_SOURCE)
                        : chatService.chatNonStreamForChannel(PROTOCOL, rawBody, null, userAgent, clientIp,
                        headers, channelId, LOG_SOURCE);
            }

            @Override
            public Flux<ServerSentEvent<String>> chatStream(String rawBody, Long channelId, HttpHeaders headers,
                                                            String userAgent, String clientIp) {
                return channelId == null
                        ? chatService.chatStream(PROTOCOL, rawBody, null, userAgent, clientIp, headers, LOG_SOURCE)
                        : chatService.chatStreamForChannel(PROTOCOL, rawBody, null, userAgent, clientIp,
                        headers, channelId, LOG_SOURCE);
            }
        }, objectMapper);
    }

    /** 兼容单元测试直接注入 gateway 替身。 */
    PlaygroundController(PlaygroundGateway playgroundGateway, ObjectMapper objectMapper) {
        this.playgroundGateway = playgroundGateway;
        this.objectMapper = objectMapper;
    }

    @PostMapping(value = "/chat", consumes = MediaType.APPLICATION_JSON_VALUE)
    public Mono<ResponseEntity<?>> chat(@RequestBody JsonNode input, ServerWebExchange exchange) {
        ObjectNode request;
        try {
            request = buildRequest(input);
        } catch (GatewayException e) {
            return Mono.error(e);
        }

        Long channelId = input.path("channelId").isNumber() ? input.path("channelId").asLong() : null;
        HttpHeaders headers = exchange.getRequest().getHeaders();
        String userAgent = headers.getFirst(HttpHeaders.USER_AGENT);
        String clientIp = exchange.getRequest().getRemoteAddress() == null
                ? null : exchange.getRequest().getRemoteAddress().getAddress().getHostAddress();
        boolean stream = request.path("stream").asBoolean(false);
        if (stream) {
            Flux<ServerSentEvent<String>> body = playgroundGateway.chatStream(
                    write(request), channelId, headers, userAgent, clientIp);
            return Mono.just(ResponseEntity.ok()
                    .contentType(MediaType.TEXT_EVENT_STREAM)
                    .body(body));
        }
        return playgroundGateway.chat(write(request), channelId, headers, userAgent, clientIp)
                .map(body -> ResponseEntity.ok().contentType(MediaType.APPLICATION_JSON).body(body));
    }

    private ObjectNode buildRequest(JsonNode input) {
        String model = text(input, "model");
        if (model == null) {
            throw invalid("model is required");
        }
        JsonNode messageNode = input.get("messages");
        if (messageNode == null || !messageNode.isArray() || messageNode.isEmpty()) {
            throw invalid("at least one message is required");
        }

        ObjectNode request = objectMapper.createObjectNode();
        request.put("model", model);
        boolean stream = !input.has("stream") || input.path("stream").asBoolean(true);
        request.put("stream", stream);
        double temperature = input.path("temperature").isNumber() ? input.path("temperature").asDouble() : 0.6;
        if (temperature < 0 || temperature > 2) throw invalid("temperature must be between 0 and 2");
        request.put("temperature", temperature);
        int maxTokens = input.path("maxTokens").isIntegralNumber() ? input.path("maxTokens").asInt() : 4096;
        if (maxTokens < 1 || maxTokens > 128000) throw invalid("maxTokens must be between 1 and 128000");
        request.put("max_tokens", maxTokens);

        ArrayNode messages = request.putArray("messages");
        String systemPrompt = text(input, "systemPrompt");
        if (systemPrompt != null) {
            messages.addObject().put("role", "system").put("content", systemPrompt);
        }
        for (JsonNode message : messageNode) {
            String role = text(message, "role");
            String content = text(message, "content");
            if (!(List.of("user", "assistant").contains(role)) || content == null) {
                throw invalid("messages only support user/assistant text content");
            }
            messages.addObject().put("role", role).put("content", content);
        }
        if (messages.findValuesAsText("role").stream().noneMatch("user"::equals)) {
            throw invalid("at least one user message is required");
        }
        return request;
    }

    private String text(JsonNode node, String field) {
        JsonNode value = node == null ? null : node.get(field);
        return value == null || value.isNull() || !value.isTextual() || value.asText().isBlank()
                ? null : value.asText().trim();
    }

    private GatewayException invalid(String message) {
        return new GatewayException(400, "invalid_request_error", "invalid_playground_request", message);
    }

    private String write(ObjectNode request) {
        try {
            return objectMapper.writeValueAsString(request);
        } catch (Exception e) {
            throw invalid("failed to build playground request");
        }
    }

    interface PlaygroundGateway {
        Mono<String> chat(String rawBody, Long channelId, HttpHeaders headers, String userAgent, String clientIp);

        default Flux<ServerSentEvent<String>> chatStream(String rawBody, Long channelId, HttpHeaders headers,
                                                         String userAgent, String clientIp) {
            return Flux.error(new UnsupportedOperationException("stream not configured"));
        }
    }
}
