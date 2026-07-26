package com.banlan.prismgate.gateway.exception;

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
 * - 对外 {@code error.message} 经 {@link ClientSafeErrors#sanitizeForClient} 消毒，
 *   禁止 URL / channelId / 渠道名 / 上游原始 body 等 target 信息；
 * - 完整细节只写服务端日志与 usage_log/debug（业务层写入）。
 */
@Slf4j
@ControllerAdvice
public class GlobalExceptionHandler {

    private static final String GENERIC_INTERNAL_ERROR = "internal server error";

    @ExceptionHandler(GatewayException.class)
    public ResponseEntity<ErrorResponse> handleGateway(GatewayException e) {
        // internalDetail 只进日志；HTTP 体仅 public message（构造时已消毒，再 sanitize 一次兜底）
        log.warn("GatewayException: status={}, code={}, public={}, internal={}",
                e.getHttpStatus(), e.getCode(), e.getPublicMessage(), e.logMessage());
        String publicMsg = ClientSafeErrors.sanitizeForClient(e.getPublicMessage());
        ErrorResponse resp = new ErrorResponse(
                new ErrorResponse.ErrorDetail(publicMsg, e.getType(), e.getCode()));
        return ResponseEntity.status(e.getHttpStatus()).body(resp);
    }

    @ExceptionHandler(NoResourceFoundException.class)
    public ResponseEntity<ErrorResponse> handleNotFound(NoResourceFoundException e) {
        // 路径本身可对调用方可见（不含渠道 target）
        ErrorResponse resp = new ErrorResponse(
                new ErrorResponse.ErrorDetail(
                        ClientSafeErrors.sanitizeForClient(e.getMessage()),
                        "not_found", "not_found"));
        return ResponseEntity.status(HttpStatus.NOT_FOUND).body(resp);
    }

    /**
     * 业务层漏转时的兜底：绝不回吐上游 body / URL。
     */
    @ExceptionHandler(WebClientResponseException.class)
    public ResponseEntity<ErrorResponse> handleUpstream(WebClientResponseException e) {
        int status = e.getStatusCode().value();
        log.warn("Unwrapped WebClientResponseException: status={}, body={}",
                status, e.getResponseBodyAsString());
        ErrorResponse resp = new ErrorResponse(new ErrorResponse.ErrorDetail(
                ClientSafeErrors.publicUpstream(status),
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
