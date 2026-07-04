package com.banlan.llmgateway.core.codec;

import com.banlan.llmgateway.core.ir.UnifiedStreamChunk;
import org.springframework.http.codec.ServerSentEvent;
import reactor.core.publisher.Flux;

/**
 * 流式编解码器: 上游 SSE -> IR chunks -> 客户端 SSE.
 *   decodeUpstreamStream: 上游 SSE event 流 -> IR chunk 流
 *   encodeClientStream:  IR chunk 流 -> 客户端 SSE event 流 (由 Spring SSE writer 输出)
 *
 * 输入用 ServerSentEvent<String> (含 event/id/data, Anthropic 需 event 类型), 输出同理.
 */
public interface StreamCodec {
    String protocol();
    Flux<UnifiedStreamChunk> decodeUpstreamStream(Flux<ServerSentEvent<String>> upstream);
    Flux<ServerSentEvent<String>> encodeClientStream(Flux<UnifiedStreamChunk> chunks);
}
