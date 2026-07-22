package com.banlan.prismgate.admin.dto;

import com.banlan.prismgate.infra.entity.Channel;

/**
 * 路由结果：选中的渠道 + 上游真实模型名。
 */
public record SelectedChannel(Channel channel, String upstreamModel) {}
