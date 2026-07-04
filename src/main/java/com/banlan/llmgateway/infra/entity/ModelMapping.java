package com.banlan.llmgateway.infra.entity;

import com.baomidou.mybatisplus.annotation.IdType;
import com.baomidou.mybatisplus.annotation.TableId;
import com.baomidou.mybatisplus.annotation.TableName;
import lombok.Data;

/**
 * 模型映射：抽象 model ID → 渠道 + 上游真实模型名。
 */
@Data
@TableName("model_mapping")
public class ModelMapping {
    @TableId(type = IdType.AUTO)
    private Long id;
    private String gatewayModel;   // 对外抽象名
    private Long channelId;
    private String upstreamModel;  // 上游真实名
    private Integer enabled;
}
