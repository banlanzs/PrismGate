package com.banlan.llmgateway.core.codec;

import com.banlan.llmgateway.core.ir.UnifiedChatRequest;

/**
 * 请求编解码器: 入口 decode(原始body->IR) + 出口 encode(IR->上游协议body).
 * 每个协议一套实现 (OpenAIChatCodec/AnthropicCodec/GeminiCodec), 由 CodecRegistry 按 protocol 取.
 */
public interface RequestCodec {
    String protocol();
    UnifiedChatRequest decode(String rawBody);
    String encode(UnifiedChatRequest req);
}
