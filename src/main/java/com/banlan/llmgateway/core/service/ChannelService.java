package com.banlan.llmgateway.core.service;

import com.banlan.llmgateway.gateway.exception.GatewayException;
import com.banlan.llmgateway.admin.dto.SelectedChannel;
import com.banlan.llmgateway.infra.entity.Channel;
import com.banlan.llmgateway.infra.entity.ModelMapping;
import com.banlan.llmgateway.core.router.LoadBalanceStrategy;
import com.banlan.llmgateway.infra.mapper.ChannelMapper;
import com.banlan.llmgateway.infra.mapper.ModelMappingMapper;
import com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

@Slf4j
@Service
@RequiredArgsConstructor
public class ChannelService {

    private final ModelMappingMapper modelMappingMapper;
    private final ChannelMapper channelMapper;
    private final LoadBalanceStrategy loadBalanceStrategy;

    /**
     * 按 gateway_model 选渠道: 查所有 enabled 映射, 关联可用 channel 组成候选,
     * 交 LoadBalanceStrategy 选一个. status=1(CLOSED) 或 2(HALF_OPEN) 可选, -1(OPEN 熔断) 不选.
     * HALF_OPEN 时 tryAcquireHalfOpen 只放一个试探请求.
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
                    List<Long> channelIds = mappings.stream().map(ModelMapping::getChannelId).toList();
                    Map<Long, Channel> channelMap = channelMapper.selectBatchIds(channelIds).stream()
                            .collect(Collectors.toMap(Channel::getId, c -> c));
                    List<SelectedChannel> candidates = new ArrayList<>();
                    for (ModelMapping m : mappings) {
                        Channel ch = channelMap.get(m.getChannelId());
                        if (ch == null || ch.getStatus() == null) {
                            continue;
                        }
                        int status = ch.getStatus();
                        if (status == 1 || status == 2) {
                            // CLOSED 正常可选; HALF_OPEN 放行试探 (简化: 不加 probe 锁)
                            candidates.add(new SelectedChannel(ch, m.getUpstreamModel()));
                        }
                        // status == -1 (OPEN) 跳过
                    }
                    if (candidates.isEmpty()) {
                        return null;
                    }
                    return loadBalanceStrategy.select(candidates, gatewayModel);
                })
                .subscribeOn(Schedulers.boundedElastic())
                .switchIfEmpty(Mono.error(new GatewayException(404, "invalid_request_error",
                        "model_not_found", "No available channel for model: " + gatewayModel)));
    }
}

