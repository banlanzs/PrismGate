package com.banlan.prismgate.admin.service;

import com.banlan.prismgate.core.service.ImageService;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;

import java.util.Map;

/**
 * 测试场生图：委托 {@link ImageService}，固定 channelId，log_source=playground。
 */
@Service
@RequiredArgsConstructor
public class PlaygroundImageService {

    private static final String LOG_SOURCE = "playground";

    private final ImageService imageService;

    public Mono<Map<String, Object>> generate(Long channelId, String gatewayModel, String prompt,
                                              String size, Integer n) {
        return generate(channelId, gatewayModel, prompt, size, n, null, null, null, null, null);
    }

    public Mono<Map<String, Object>> generate(Long channelId, String gatewayModel, String prompt,
                                              String size, Integer n, String userAgent, String clientIp) {
        return generate(channelId, gatewayModel, prompt, size, n, null, null, null, userAgent, clientIp);
    }

    public Mono<Map<String, Object>> generate(Long channelId, String gatewayModel, String prompt,
                                              String size, Integer n, String responseFormat,
                                              String userAgent, String clientIp) {
        return generate(channelId, gatewayModel, prompt, size, n, responseFormat, null, null,
                userAgent, clientIp);
    }

    public Mono<Map<String, Object>> generate(Long channelId, String gatewayModel, String prompt,
                                              String size, Integer n, String responseFormat,
                                              String aspectRatio, String resolution,
                                              String userAgent, String clientIp) {
        return imageService.generateForChannel(channelId, gatewayModel, prompt, size, n, responseFormat,
                aspectRatio, resolution, null, userAgent, clientIp, LOG_SOURCE);
    }
}
