package com.banlan.llmgateway.infra.entity;

import com.baomidou.mybatisplus.annotation.IdType;
import com.baomidou.mybatisplus.annotation.TableField;
import com.baomidou.mybatisplus.annotation.TableId;
import com.baomidou.mybatisplus.annotation.TableName;
import lombok.Data;

import java.time.LocalDateTime;

/**
 * 原始上游请求/响应：1:1 关联 usage_log（usage_log_id 唯一），用于故障诊断。
 * 仅在日志采集开启时写入；由 usage_log 的 ON DELETE CASCADE 联动清理。
 * 对应 V6__usage_log_extend.sql 的 debug_log 表。
 */
@Data
@TableName("debug_log")
public class DebugLog {
    @TableId(type = IdType.AUTO)
    private Long id;

    /** 1:1 关联 usage_log.id，作为本表唯一键。 */
    private Long usageLogId;

    private LocalDateTime createdAt;

    /** HTTP method，如 POST。 */
    private String reqMethod;

    /** 上游完整请求 URL。 */
    private String reqUrl;

    /** 请求头 JSON 字符串。 */
    @TableField(value = "req_headers")
    private String reqHeaders;

    /** 请求体原始字节（上游协议格式的 JSON，非 IR）。 */
    @TableField(value = "req_body")
    private byte[] reqBody;

    /** 上游 HTTP 状态码。 */
    private Integer respStatus;

    /** 响应头 JSON 字符串。 */
    @TableField(value = "resp_headers")
    private String respHeaders;

    /** 响应体原始字节（非流式完整响应，或流式拼接）。 */
    @TableField(value = "resp_body")
    private byte[] respBody;
}
