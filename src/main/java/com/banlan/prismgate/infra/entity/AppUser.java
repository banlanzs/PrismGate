package com.banlan.prismgate.infra.entity;

import com.baomidou.mybatisplus.annotation.IdType;
import com.baomidou.mybatisplus.annotation.TableId;
import com.baomidou.mybatisplus.annotation.TableName;
import lombok.Data;

import java.time.LocalDateTime;

/**
 * 网关用户。
 */
@Data
@TableName("app_user")
public class AppUser {
    @TableId(type = IdType.AUTO)
    private Long id;
    private String username;
    private String apiKey;
    private Long quotaToken;
    private Long usedToken;
    private Long quotaRequests;
    private Long usedRequests;
    private Integer status;        // 1=启用 0=禁用
    /** JSON arrays; blank means unrestricted. */
    private String allowedChannelIds;
    /** JSON arrays; blank means unrestricted. */
    private String allowedModels;

    // ===== 令牌级限流 / 客户端控制 =====
    // 仅在系统设置里对应维度的全局开关关闭时生效；全局开启时这些列被忽略。

    private Integer rateUserEnabled;      // 1=该令牌启用用户 RPM
    private Integer rateUserMax;
    private Integer rateUserWindow;
    private Integer rateIpEnabled;        // 1=该令牌启用 IP RPM（该令牌下的每个来源 IP）
    private Integer rateIpMax;
    private Integer rateIpWindow;
    private Integer concurrencyEnabled;   // 1=该令牌启用并发限制（该令牌下的每个来源 IP）
    private Integer concurrencyMax;
    private Integer uaAllowlistEnabled;   // 1=该令牌启用 UA 白名单
    /** 逗号分隔的 UA 前缀；启用但为空视为全部拒绝，与全局语义一致。 */
    private String uaAllowlist;

    private LocalDateTime createdAt;
}
