package com.banlan.llmgateway.infra.entity;

import com.baomidou.mybatisplus.annotation.IdType;
import com.baomidou.mybatisplus.annotation.TableId;
import com.baomidou.mybatisplus.annotation.TableName;
import lombok.Data;

import java.time.LocalDateTime;

/**
 * 渠道的多个 API Key. 一个 Channel 可挂 N 个 ChannelKey, 独立状态/失败计数/熔断.
 *
 * <h3>状态机</h3>
 * <pre>
 *   1  CLOSED     - 启用. key 级失败 fail_count++, 达阈值(5) -> OPEN.
 *   0  DISABLED   - 管理员禁用 (admin 主动, 与熔断无关).
 *  -1  OPEN       - 熔断不选. last_check_time=下次可探测时间.
 *   2  HALF_OPEN  - 冷却到期后试探. 成功 -> CLOSED; 失败 -> 再 OPEN.
 * </pre>
 *
 * <p>语义值域与 {@link Channel#getStatus()} 对齐, 复用 HealthService 的 cooldown 公式.</p>
 */
@Data
@TableName("channel_key")
public class ChannelKey {
    @TableId(type = IdType.AUTO)
    private Long id;

    /** 外键 → channel.id (V15 DDL FK ON DELETE CASCADE). */
    private Long channelId;

    /** API Key 明文. TODO: 与 channel.api_key 同等级, 后期完善 AES 加密. */
    private String keyValue;

    /** 渠道内 0-based 序号 (同 channel 内唯一, 删除不复用). */
    private Integer keyIndex;

    /** 1=启用 0=禁用 -1=熔断 2=HALF_OPEN. */
    private Integer status;

    /** 连续失败计数 (成功清零). */
    private Integer failCount;

    /** 累计 OPEN 次数 (用于指数退避). */
    private Integer openCount;

    /** 当前 OPEN 截止时间戳 (epoch ms), 与 ccLoad CooldownUntil 对齐. */
    private Long cooldownUntil;

    /** 当前 OPEN 时长 (ms), 便于排查. */
    private Long cooldownDurationMs;

    /** 最近一次失败时间. */
    private LocalDateTime lastFailureAt;

    /** 半开扫描用: 冷却到期时间 (HealthService.lastCheckTime 语义对齐). */
    private LocalDateTime lastCheckTime;

    private LocalDateTime createdAt;
    private LocalDateTime updatedAt;
}