package com.banlan.prismgate.gateway.exception;

import lombok.Getter;

/**
 * 网关业务异常：HTTP 状态 + type/code + 客户端可见 message。
 *
 * <p>约束：{@link #getMessage()} 与 {@link #getPublicMessage()} 必须是对客户端安全的文案，
 * 禁止 URL / host / channelId / 渠道名 / 上游原始 body。排障细节放 {@link #getInternalDetail()}，
 * 仅写服务端日志 / usage_log，不进入 HTTP 响应体。
 */
@Getter
public class GatewayException extends RuntimeException {
    private final int httpStatus;
    private final String type;
    private final String code;
    /** 仅运维可见；可 null。 */
    private final String internalDetail;

    public GatewayException(int httpStatus, String type, String code, String message) {
        this(httpStatus, type, code, message, null);
    }

    public GatewayException(int httpStatus, String type, String code, String publicMessage,
                            String internalDetail) {
        super(ClientSafeErrors.sanitizeForClient(publicMessage));
        this.httpStatus = httpStatus;
        this.type = type;
        this.code = code;
        this.internalDetail = internalDetail;
    }

    /** 与 {@link #getMessage()} 相同：始终是客户端安全文案。 */
    public String getPublicMessage() {
        return getMessage();
    }

    /** 日志用：优先内部细节，否则回退公共文案。 */
    public String logMessage() {
        if (internalDetail != null && !internalDetail.isBlank()) {
            return internalDetail;
        }
        return getMessage();
    }
}
