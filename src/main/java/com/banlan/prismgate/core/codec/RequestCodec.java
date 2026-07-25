package com.banlan.prismgate.core.codec;

import com.banlan.prismgate.core.ir.UnifiedChatRequest;
import com.fasterxml.jackson.databind.JsonNode;

/**
 * 请求编解码器: 入口 decode(原始body->IR) + 出口 encode(IR->上游协议body).
 * 每个协议一套实现 (OpenAIChatCodec/AnthropicCodec/GeminiCodec), 由 CodecRegistry 按 protocol 取.
 */
public interface RequestCodec {
    String protocol();
    UnifiedChatRequest decode(String rawBody);

    /**
     * 使用入口已经解析的 JSON 树解码，避免跨协议链路再次 readTree。
     * 旧实现只需实现字符串入口即可保持兼容。
     */
    default UnifiedChatRequest decode(JsonNode body) {
        return decode(body == null ? null : body.toString());
    }

    String encode(UnifiedChatRequest req);
}
