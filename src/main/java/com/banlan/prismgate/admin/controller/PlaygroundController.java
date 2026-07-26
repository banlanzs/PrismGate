package com.banlan.prismgate.admin.controller;

import com.banlan.prismgate.admin.service.PlaygroundImageService;
import com.banlan.prismgate.core.service.ChatService;
import com.banlan.prismgate.gateway.exception.GatewayException;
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
import java.util.Map;

/**
 * 控制台测试场：对话复用 ChatService；生图走 {@link PlaygroundImageService}（完整 baseUrl 透传）。
 */
@RestController
@RequestMapping("/api/playground")
public class PlaygroundController {

    private static final String PROTOCOL = "OPENAI_CHAT";
    /** 请求日志 log_source；前端「用户」列展示为「测试场」。 */
    private static final String LOG_SOURCE = "playground";
    private final PlaygroundGateway playgroundGateway;
    private final PlaygroundImageService imageService;
    private final ObjectMapper objectMapper;

    @org.springframework.beans.factory.annotation.Autowired
    public PlaygroundController(ChatService chatService, PlaygroundImageService imageService,
                                ObjectMapper objectMapper) {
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
        }, imageService, objectMapper);
    }

    /** 兼容单元测试直接注入 gateway 替身。 */
    PlaygroundController(PlaygroundGateway playgroundGateway, ObjectMapper objectMapper) {
        this(playgroundGateway, null, objectMapper);
    }

    PlaygroundController(PlaygroundGateway playgroundGateway, PlaygroundImageService imageService,
                         ObjectMapper objectMapper) {
        this.playgroundGateway = playgroundGateway;
        this.imageService = imageService;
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

    /** 测试场生图：指定 IMAGE 渠道 + 模型 + prompt；写入 usage_log（log_source=playground）。 */
    @PostMapping(value = "/image", consumes = MediaType.APPLICATION_JSON_VALUE)
    public Mono<Map<String, Object>> image(@RequestBody JsonNode input, ServerWebExchange exchange) {
        if (imageService == null) {
            return Mono.error(new GatewayException(500, "internal_error", "image_service_missing",
                    "image service not configured"));
        }
        Long channelId = input.path("channelId").isNumber() ? input.path("channelId").asLong() : null;
        String model = text(input, "model");
        String prompt = text(input, "prompt");
        if (prompt == null) {
            // 兼容前端把最后一条 user 消息当 prompt
            JsonNode messages = input.get("messages");
            if (messages != null && messages.isArray()) {
                for (int i = messages.size() - 1; i >= 0; i--) {
                    JsonNode m = messages.get(i);
                    if ("user".equals(text(m, "role"))) {
                        prompt = text(m, "content");
                        break;
                    }
                }
            }
        }
        String size = text(input, "size");
        String responseFormat = text(input, "response_format");
        if (responseFormat == null) responseFormat = text(input, "responseFormat");
        String aspectRatio = text(input, "aspect_ratio");
        if (aspectRatio == null) aspectRatio = text(input, "aspectRatio");
        String resolution = text(input, "resolution");
        Integer n = input.path("n").isIntegralNumber() ? input.path("n").asInt() : null;
        HttpHeaders headers = exchange.getRequest().getHeaders();
        String userAgent = headers.getFirst(HttpHeaders.USER_AGENT);
        String clientIp = exchange.getRequest().getRemoteAddress() == null
                ? null : exchange.getRequest().getRemoteAddress().getAddress().getHostAddress();
        return imageService.generate(channelId, model, prompt, size, n, responseFormat,
                aspectRatio, resolution, userAgent, clientIp);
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
