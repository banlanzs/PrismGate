package com.banlan.llmgateway.gateway.exception;

import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ControllerAdvice;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.reactive.function.client.WebClientResponseException;
import org.springframework.web.reactive.resource.NoResourceFoundException;

/**
 * 全局异常处理：统一转成 OpenAI 错误格式。
 *
 * 安全约束：
 * - {@code GatewayException.message} 由网关自行构造，可以外露；
 * - 其它未预期异常的 {@link Exception#getMessage()} 可能包含 SQL 片段、内部字段名或类路径，
 *   一律替换成通用文案，真实错误只写到日志（含 stacktrace）供运维排障。
 */
@Slf4j
@ControllerAdvice
public class GlobalExceptionHandler {

    private static final String GENERIC_INTERNAL_ERROR = "internal server error";

    @ExceptionHandler(GatewayException.class)
    public ResponseEntity<ErrorResponse> handleGateway(GatewayException e) {
        log.warn("GatewayException: code={}, msg={}", e.getCode(), e.getMessage());
        ErrorResponse resp = new ErrorResponse(
                new ErrorResponse.ErrorDetail(e.getMessage(), e.getType(), e.getCode()));
        return ResponseEntity.status(e.getHttpStatus()).body(resp);
    }

    @ExceptionHandler(NoResourceFoundException.class)
    public ResponseEntity<ErrorResponse> handleNotFound(NoResourceFoundException e) {
        // NoResourceFoundException 的 message 只含请求路径，无内部信息，可以透出。
        ErrorResponse resp = new ErrorResponse(
                new ErrorResponse.ErrorDetail(e.getMessage(), "not_found", "not_found"));
        return ResponseEntity.status(HttpStatus.NOT_FOUND).body(resp);
    }

    /**
     * ChatService/AdminService 已在业务层把 WebClientResponseException 转成 GatewayException 502，
     * 这里兜底拦一层，防止某个调用点漏掉时把上游原始 body（可能含 provider 内部 hint）直接回吐给客户端。
     */
    @ExceptionHandler(WebClientResponseException.class)
    public ResponseEntity<ErrorResponse> handleUpstream(WebClientResponseException e) {
        log.warn("Unwrapped WebClientResponseException: status={}, body={}",
                e.getStatusCode().value(), e.getResponseBodyAsString());
        ErrorResponse resp = new ErrorResponse(new ErrorResponse.ErrorDetail(
                "upstream returned " + e.getStatusCode().value(),
                "upstream_error", "upstream_error"));
        return ResponseEntity.status(HttpStatus.BAD_GATEWAY).body(resp);
    }

    @ExceptionHandler(Exception.class)
    public ResponseEntity<ErrorResponse> handleOther(Exception e) {
        // 真实错误（含 stacktrace）只写日志；响应体不携带 e.getMessage()，避免泄漏 SQL/类路径/内部字段名。
        log.error("Unhandled exception", e);
        ErrorResponse resp = new ErrorResponse(
                new ErrorResponse.ErrorDetail(GENERIC_INTERNAL_ERROR, "internal_error", "internal_error"));
        return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR).body(resp);
    }
}
