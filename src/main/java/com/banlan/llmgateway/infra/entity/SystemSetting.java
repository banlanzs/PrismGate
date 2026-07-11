package com.banlan.llmgateway.infra.entity;

import com.baomidou.mybatisplus.annotation.IdType;
import com.baomidou.mybatisplus.annotation.TableId;
import com.baomidou.mybatisplus.annotation.TableName;
import lombok.Data;

import java.time.LocalDateTime;

/**
 * 系统设置 (key-value). 运行时可改, 前端设置页直接读写.
 * 与 application.yml 的 gateway.log.* 不同 — yml 是启动默认值, 本表是运行态覆盖.
 */
@Data
@TableName("system_setting")
public class SystemSetting {
    /** 设置 key, 如 debug_log_enabled. 主键, IdType.INPUT (非自增). */
    @TableId(type = IdType.INPUT)
    private String settingKey;
    private String settingValue;
    private LocalDateTime updatedAt;
}
