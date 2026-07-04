package com.banlan.llmgateway.gateway.exception;

/**
 * OpenAI 风格错误响应体：{"error":{"message":..,"type":..,"code":..}}
 */
public record ErrorResponse(ErrorDetail error) {
    public record ErrorDetail(String message, String type, String code) {}
}
