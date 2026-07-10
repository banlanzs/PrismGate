package com.banlan.llmgateway.infra.entity;

import com.baomidou.mybatisplus.annotation.IdType;
import com.baomidou.mybatisplus.annotation.TableId;
import com.baomidou.mybatisplus.annotation.TableName;
import lombok.Data;

import java.time.LocalDateTime;

/**
 * 用量记录: 每次请求异步落盘一行.
 * 转换链路有 token (走 IR 解析), 透传 token 为 null (不解析上游响应).
 */
@Data
@TableName("usage_log")
public class UsageLog {
    @TableId(type = IdType.AUTO)
    private Long id;
    private Long userId;
    private Long channelId;
    private String ingressProtocol;
    private String egressProtocol;
    private String gatewayModel;
    private String upstreamModel;
    private Integer promptTokens;
    private Integer completionTokens;
    private Integer totalTokens;
    private java.math.BigDecimal cost;        // W7 留 null, W8 接 model_price 算
    private Integer latencyMs;
    private Integer status;                     // 1=成功 0=失败
    private String userAgent;                   // 客户端 User-Agent
    private String clientIp;                    // 客户端 IP (X-Forwarded-For 优先)
    private LocalDateTime createdAt;
}
