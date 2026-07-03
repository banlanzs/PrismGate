package com.banlan.llmgateway.controller.openai;

import com.banlan.llmgateway.service.ChatService;
import lombok.RequiredArgsConstructor;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Mono;

/**
 * OpenAI Chat Completions 入口（非流式）。
 * 流式端点 W2 实现。
 */
@RestController
@RequiredArgsConstructor
public class OpenAIChatController {

    private final ChatService chatService;

    @PostMapping(value = "/v1/chat/completions", produces = MediaType.APPLICATION_JSON_VALUE)
    public Mono<ResponseEntity<String>> chat(@RequestBody String rawBody) {
        return chatService.chatNonStream(rawBody)
                .map(body -> ResponseEntity.ok()
                        .contentType(MediaType.APPLICATION_JSON)
                        .body(body));
    }
}
