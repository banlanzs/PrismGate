package com.banlan.llmgateway.gateway.exception;

import lombok.Getter;

/**
 * 网关业务异常：携带 HTTP 状态、type、code，由 GlobalExceptionHandler 统一转成 OpenAI 错误格式。
 */
@Getter
public class GatewayException extends RuntimeException {
    private final int httpStatus;
    private final String type;
    private final String code;

    public GatewayException(int httpStatus, String type, String code, String message) {
        super(message);
        this.httpStatus = httpStatus;
        this.type = type;
        this.code = code;
    }
}
