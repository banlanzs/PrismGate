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
    private LocalDateTime createdAt;
}
