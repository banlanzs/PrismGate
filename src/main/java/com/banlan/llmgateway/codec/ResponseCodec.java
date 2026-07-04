package com.banlan.llmgateway.codec;

import com.banlan.llmgateway.model.UnifiedChatResponse;

/**
 * 响应编解码器: 出口响应 decodeUpstream(上游raw->IR) + 入口响应 encodeClient(IR->客户端协议响应对象).
 * encodeClient 返回 Object (Map/POJO), 由调用方序列化为 JSON.
 */
public interface ResponseCodec {
    String protocol();
    Object encodeClient(UnifiedChatResponse resp);
    UnifiedChatResponse decodeUpstream(String raw);
}
