package com.banlan.llmgateway.service;

import com.banlan.llmgateway.common.exception.GatewayException;
import com.banlan.llmgateway.dto.SelectedChannel;
import com.banlan.llmgateway.entity.Channel;
import com.banlan.llmgateway.entity.ModelMapping;
import com.banlan.llmgateway.mapper.ChannelMapper;
import com.banlan.llmgateway.mapper.ModelMappingMapper;
import com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.util.List;

@Service
@RequiredArgsConstructor
public class ChannelService {

    private final ModelMappingMapper modelMappingMapper;
    private final ChannelMapper channelMapper;

    /**
     * 按 gateway_model 选渠道。W1 取第一个 enabled 映射的可用渠道。
     * W2 引入 LoadBalanceStrategy 处理多渠道轮询/加权。
     */
    public Mono<SelectedChannel> selectByModel(String gatewayModel) {
        return Mono.fromCallable(() -> {
                    List<ModelMapping> mappings = modelMappingMapper.selectList(
                            new LambdaQueryWrapper<ModelMapping>()
                                    .eq(ModelMapping::getGatewayModel, gatewayModel)
                                    .eq(ModelMapping::getEnabled, 1));
                    if (mappings.isEmpty()) {
                        return null;
                    }
                    ModelMapping mapping = mappings.get(0);
                    Channel channel = channelMapper.selectById(mapping.getChannelId());
                    if (channel == null || channel.getStatus() == null || channel.getStatus() != 1) {
                        return null;
                    }
                    return new SelectedChannel(channel, mapping.getUpstreamModel());
                })
                .subscribeOn(Schedulers.boundedElastic())
                .switchIfEmpty(Mono.error(new GatewayException(404, "invalid_request_error",
                        "model_not_found", "No available channel for model: " + gatewayModel)));
    }
}
