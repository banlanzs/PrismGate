package com.banlan.llmgateway.service;

import com.banlan.llmgateway.common.exception.GatewayException;
import com.banlan.llmgateway.dto.SelectedChannel;
import com.banlan.llmgateway.entity.Channel;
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

@Slf4j
@Service
@RequiredArgsConstructor
public class ChatService {

    private final ChannelService channelService;
    private final WebClient webClient;
    private final ObjectMapper objectMapper;

    /**
     * 阶段0 透传：解析 model → 路由选渠道 → 替换为 upstream_model → 透传上游响应。
     * 同协议透传，不走 IR decode/encode。W3 引入 Codec 后改为转换链路。
     */
    public Mono<String> chatNonStream(String rawBody) {
        JsonNode root;
        try {
            root = objectMapper.readTree(rawBody);
        } catch (Exception e) {
            return Mono.error(new GatewayException(400, "invalid_request_error", "invalid_json", "malformed request body"));
        }
        JsonNode modelNode = root.get("model");
        if (modelNode == null || modelNode.isNull()) {
            return Mono.error(new GatewayException(400, "invalid_request_error", "missing_model", "field 'model' is required"));
        }
        JsonNode streamNode = root.get("stream");
        if (streamNode != null && streamNode.asBoolean(false)) {
            return Mono.error(new GatewayException(501, "invalid_request_error",
                    "streaming_not_supported", "streaming will be implemented in W2"));
        }
        String gatewayModel = modelNode.asText();

        return channelService.selectByModel(gatewayModel)
                .flatMap(selected -> {
                    Channel channel = selected.channel();
                    String upstreamBody;
                    try {
                        ObjectNode body = (ObjectNode) objectMapper.readTree(rawBody);
                        body.put("model", selected.upstreamModel());
                        upstreamBody = objectMapper.writeValueAsString(body);
                    } catch (Exception e) {
                        return Mono.error(new GatewayException(400, "invalid_request_error", "invalid_json", "failed to process body"));
                    }
                    String url = channel.getBaseUrl().replaceAll("/+$", "") + "/chat/completions";
                    log.debug("proxy -> {} upstreamModel={} (gateway={})", url, selected.upstreamModel(), gatewayModel);
                    return webClient.post()
                            .uri(url)
                            .header("Authorization", "Bearer " + channel.getApiKey())
                            .contentType(MediaType.APPLICATION_JSON)
                            .bodyValue(upstreamBody)
                            .retrieve()
                            .bodyToMono(String.class)
                            .onErrorResume(WebClientResponseException.class, e -> {
                                log.warn("upstream error: {} {}", e.getStatusCode().value(), e.getResponseBodyAsString());
                                return Mono.error(new GatewayException(502, "upstream_error", "upstream_error",
                                        "upstream returned " + e.getStatusCode().value()));
                            })
                            .onErrorResume(e -> !(e instanceof GatewayException), e -> {
                                log.error("upstream call failed", e);
                                return Mono.error(new GatewayException(502, "upstream_error", "upstream_unreachable", e.getMessage()));
                            });
                });
    }
}
