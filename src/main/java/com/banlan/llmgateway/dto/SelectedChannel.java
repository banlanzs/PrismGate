package com.banlan.llmgateway.dto;

import com.banlan.llmgateway.entity.Channel;

/**
 * 路由结果：选中的渠道 + 上游真实模型名。
 */
public record SelectedChannel(Channel channel, String upstreamModel) {}
