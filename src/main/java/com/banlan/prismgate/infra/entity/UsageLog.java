package com.banlan.prismgate.infra.entity;

import com.baomidou.mybatisplus.annotation.IdType;
import com.baomidou.mybatisplus.annotation.TableField;
import com.baomidou.mybatisplus.annotation.TableId;
import com.baomidou.mybatisplus.annotation.TableName;
import lombok.Data;

import java.math.BigDecimal;
import java.time.LocalDateTime;

/**
 * 用量记录: 每次请求异步落盘一行.
 * 转换链路有 token (走 IR 解析), 透传 token 为 null (不解析上游响应).
 *
 * 字段对照 reference/ccLoad 的 LogEntry (V6 扩展):
 *   status_code / message / is_streaming / first_byte_ms / api_key_hash / log_source / cost_multiplier
 * 缓存 token 细分。
 */
@Data
@TableName("usage_log")
public class UsageLog {
    @TableId(type = IdType.AUTO)
    private Long id;
    /** token 用户 ID；测试场等控制台来源可为 null。 */
    private Long userId;
    private Long channelId;
    /** W11+: 实际使用的 ChannelKey.id; null=走 channel.apiKey fallback (旧渠道/单 key). */
    private Long channelKeyId;
    /** 上游 HTTP 状态码 (200/4xx/5xx)；失败时区别于 boolean status 便于排障。null = 透传未解析。 */
    private Integer statusCode;
    private String ingressProtocol;
    private String egressProtocol;
    private String gatewayModel;
    private String upstreamModel;
    private Long promptTokens;
    private Long completionTokens;
    private Long totalTokens;
    private Long cacheReadTokens;
    private Long cacheWriteTokens;
    private java.math.BigDecimal cost;        // W7 留 null, W8 接 model_price 算
    /** 渠道成本倍率快照 (默认 1)。 */
    private BigDecimal costMultiplier;
    private Integer latencyMs;
    /** 上游首字节响应耗时 (毫秒)。流式=首个 chunk，非流式=整响应。 */
    private Integer firstByteMs;
    /** 是否流式请求 1/0。 */
    private Integer isStreaming;
    private Integer status;                     // 1=成功 0=失败 (保留兼容字段，statusCode 细化)
    /** 成功 "ok"，失败为异常摘要。 */
    private String message;
    /** 上游 api_key 的 SHA256，用于精确定位 key 不泄露明文。 */
    private String apiKeyHash;
    /** 日志来源 proxy / manual_test 等，默认 proxy。 */
    private String logSource;
    /** 客户端原始请求体（截断至 64KB），失败时无需开启 debug_log 即可排障。 */
    private String requestBody;
    private String userAgent;                   // 客户端 User-Agent
    private String clientIp;                    // 客户端 IP (X-Forwarded-For 优先)
    private LocalDateTime createdAt;

    /** 关联的调试日志（瞬态，不落 usage_log 表；LogService 写入后置到 debug_log）。 */
    @TableField(exist = false)
    private DebugLog debugLog;

    /** Lite 模式：待入库标记。true 表示该日志尚未 INSERT，由 BatchWriter 用 insert 代替 updateById。 */
    @TableField(exist = false)
    private boolean litePending;
}
