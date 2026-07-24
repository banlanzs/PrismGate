package com.banlan.prismgate.infra.entity;

import com.baomidou.mybatisplus.annotation.IdType;
import com.baomidou.mybatisplus.annotation.TableField;
import com.baomidou.mybatisplus.annotation.TableId;
import com.baomidou.mybatisplus.annotation.TableName;
import com.fasterxml.jackson.annotation.JsonIgnore;
import lombok.Data;

import java.time.LocalDateTime;
import java.util.List;

/**
 * 渠道：上游接入点 + base_url + 上游协议类型 + 多个 API Key.
 *
 * <p>W11 起 Key 存储从 {@code apiKey} 单字段升级为 {@code channel_key} 子表 (1:N).
 *    {@code apiKey} 字段保留作 fallback: 旧渠道/单 key 场景运行时仍可读取.</p>
 */
@Data
@TableName("channel")
public class Channel {
    @TableId(type = IdType.AUTO)
    private Long id;
    private String name;
    private String providerType;   // OPENAI / ANTHROPIC / GEMINI / IMAGE(生图) / DEEPSEEK / QWEN
    private String protocol;       // 上游协议: OPENAI_CHAT / ANTHROPIC / GEMINI / OPENAI_RESPONSES / IMAGE
    private String baseUrl;

    /** 生图渠道：不参与对话 Codec / 负载均衡，baseUrl 为完整端点。 */
    public static final String PROVIDER_IMAGE = "IMAGE";
    public static final String PROTOCOL_IMAGE = "IMAGE";

    /** 运行时判断；非 DB 字段，禁止参与 JSON 导入导出（否则反序列化出现未知 imageChannel）。 */
    @JsonIgnore
    public boolean isImageChannel() {
        return PROVIDER_IMAGE.equalsIgnoreCase(providerType) || PROTOCOL_IMAGE.equalsIgnoreCase(protocol);
    }

    /**
     * W11 起建议改用 {@code channel_key} 表; 本字段保留作运行时 fallback.
     * 新建/更新渠道时若 {@code channel_key} 表非空, 本字段可置 null.
     */
    @Deprecated
    private String apiKey;         // TODO: AES 加密（后期完善）

    private Integer weight;
    private Integer priority;
    private Integer status;        // 1=启用 0=禁用 -1=熔断 2=HALF_OPEN
    private Integer failCount;     // 连续失败次数
    private Integer openCount;     // 累计 OPEN 次数 (用于指数退避)
    private String models;         // 上游模型列表 JSON，如 ["gpt-4o","gpt-4o-mini"]
    private LocalDateTime lastCheckTime;  // 下次可探测时间 (指数退避后)
    private LocalDateTime createdAt;
    private LocalDateTime updatedAt;

    /** 瞬态: 该渠道的多个 Key (admin 列表用, 不落 channel 表). */
    @TableField(exist = false)
    private List<ChannelKey> keys;
}
