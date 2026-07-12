package com.banlan.llmgateway.gateway.exception;

import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ControllerAdvice;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.reactive.resource.NoResourceFoundException;

/**
 * 全局异常处理：统一转成 OpenAI 错误格式。
 */
@Slf4j
@ControllerAdvice
public class GlobalExceptionHandler {

    @ExceptionHandler(GatewayException.class)
    public ResponseEntity<ErrorResponse> handleGateway(GatewayException e) {
        log.warn("GatewayException: code={}, msg={}", e.getCode(), e.getMessage());
        ErrorResponse resp = new ErrorResponse(
                new ErrorResponse.ErrorDetail(e.getMessage(), e.getType(), e.getCode()));
        return ResponseEntity.status(e.getHttpStatus()).body(resp);
    }

    @ExceptionHandler(NoResourceFoundException.class)
    public ResponseEntity<ErrorResponse> handleNotFound(NoResourceFoundException e) {
        ErrorResponse resp = new ErrorResponse(
                new ErrorResponse.ErrorDetail(e.getMessage(), "not_found", "not_found"));
        return ResponseEntity.status(HttpStatus.NOT_FOUND).body(resp);
    }

    @ExceptionHandler(Exception.class)
    public ResponseEntity<ErrorResponse> handleOther(Exception e) {
        log.error("Unhandled exception", e);
        ErrorResponse resp = new ErrorResponse(
                new ErrorResponse.ErrorDetail(e.getMessage(), "internal_error", "internal_error"));
        return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR).body(resp);
    }
}
