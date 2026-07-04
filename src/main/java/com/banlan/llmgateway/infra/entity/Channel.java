package com.banlan.llmgateway.infra.entity;

import com.baomidou.mybatisplus.annotation.IdType;
import com.baomidou.mybatisplus.annotation.TableId;
import com.baomidou.mybatisplus.annotation.TableName;
import lombok.Data;

import java.time.LocalDateTime;

/**
 * 渠道：一个上游 API Key + base_url + 上游协议类型。
 */
@Data
@TableName("channel")
public class Channel {
    @TableId(type = IdType.AUTO)
    private Long id;
    private String name;
    private String providerType;   // OPENAI / ANTHROPIC / GEMINI / DEEPSEEK / QWEN
    private String protocol;       // 上游协议: OPENAI_CHAT / ANTHROPIC / GEMINI
    private String baseUrl;
    private String apiKey;         // TODO: AES 加密（后期完善）
    private Integer weight;
    private Integer priority;
    private Integer status;        // 1=启用 0=禁用 -1=熔断
    private Integer failCount;
    private LocalDateTime lastCheckTime;
    private LocalDateTime createdAt;
    private LocalDateTime updatedAt;
}
