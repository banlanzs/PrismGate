package com.banlan.llmgateway.core.codec;

import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * Codec 注册表: Spring 注入所有 RequestCodec/ResponseCodec/StreamCodec bean, 按 protocol 建 Map.
 * 开闭原则: 新增协议只需加 @Component Codec, 无需改本类.
 */
@Slf4j
@Component
public class CodecRegistry {

    private final Map<String, RequestCodec> reqCodecs;
    private final Map<String, ResponseCodec> respCodecs;
    private final Map<String, StreamCodec> streamCodecs;

    public CodecRegistry(List<RequestCodec> reqs, List<ResponseCodec> resps, List<StreamCodec> streams) {
        this.reqCodecs = reqs.stream().collect(Collectors.toMap(RequestCodec::protocol, c -> c, (a, b) -> a));
        this.respCodecs = resps.stream().collect(Collectors.toMap(ResponseCodec::protocol, c -> c, (a, b) -> a));
        this.streamCodecs = streams.stream().collect(Collectors.toMap(StreamCodec::protocol, c -> c, (a, b) -> a));
        log.info("CodecRegistry loaded: request={}, response={}, stream={}",
                reqCodecs.keySet(), respCodecs.keySet(), streamCodecs.keySet());
    }

    public RequestCodec req(String protocol) {
        return reqCodecs.get(protocol);
    }

    public ResponseCodec resp(String protocol) {
        return respCodecs.get(protocol);
    }

    public StreamCodec stream(String protocol) {
        return streamCodecs.get(protocol);
    }
}
