package com.banlan.llmgateway.core.service;

import com.banlan.llmgateway.admin.dto.SelectedChannel;
import com.banlan.llmgateway.core.router.LoadBalanceStrategy;
import com.banlan.llmgateway.gateway.exception.GatewayException;
import com.banlan.llmgateway.infra.entity.AppUser;
import com.banlan.llmgateway.infra.entity.Channel;
import com.banlan.llmgateway.infra.entity.ModelMapping;
import com.banlan.llmgateway.infra.mapper.AppUserMapper;
import com.banlan.llmgateway.infra.mapper.ChannelMapper;
import com.banlan.llmgateway.infra.mapper.ModelMappingMapper;
import com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

@Slf4j
@Service
@RequiredArgsConstructor
public class ChannelService {
    private static final ObjectMapper JSON = new ObjectMapper();
    private final ModelMappingMapper modelMappingMapper;
    private final ChannelMapper channelMapper;
    private final AppUserMapper appUserMapper;
    private final LoadBalanceStrategy loadBalanceStrategy;

    public Mono<SelectedChannel> selectByModel(String gatewayModel) {
        return selectByModel(gatewayModel, null);
    }

    /** 返回按优先级+权重排序后的首选渠道（向后兼容）。 */
    public Mono<SelectedChannel> selectByModel(String gatewayModel, Long userId) {
        return listCandidates(gatewayModel, userId)
                .map(list -> list.get(0));
    }

    /** 测试场指定渠道时，按网关模型解析该渠道的上游模型，不参与其它渠道负载均衡。 */
    public Mono<SelectedChannel> selectByChannel(Long channelId, String gatewayModel) {
        return Mono.fromCallable(() -> {
            ModelMapping mapping = modelMappingMapper.selectOne(new LambdaQueryWrapper<ModelMapping>()
                    .eq(ModelMapping::getChannelId, channelId)
                    .eq(ModelMapping::getGatewayModel, gatewayModel)
                    .eq(ModelMapping::getEnabled, 1));
            Channel channel = channelMapper.selectById(channelId);
            if (mapping == null || channel == null
                    || channel.getStatus() == null || (channel.getStatus() != 1 && channel.getStatus() != 2)) {
                return null;
            }
            return new SelectedChannel(channel, mapping.getUpstreamModel());
        }).subscribeOn(Schedulers.boundedElastic())
                .flatMap(selected -> selected == null
                        ? Mono.error(new GatewayException(404, "invalid_request_error", "channel_model_not_found",
                                "No available model mapping for channel: " + channelId))
                        : Mono.just(selected));
    }

    /**
     * 返回按优先级+权重排序后的有序候选列表（ChatService 失败时按序 failover）。
     * 仅 status=1(CLOSED) 或 2(HALF_OPEN) 的渠道进入候选。
     */
    public Mono<List<SelectedChannel>> listCandidates(String gatewayModel, Long userId) {
        return Mono.fromCallable(() -> {
            AppUser user = userId == null ? null : appUserMapper.selectById(userId);
            Set<String> allowedModels = stringScope(user == null ? null : user.getAllowedModels());
            Set<Long> allowedChannels = longScope(user == null ? null : user.getAllowedChannelIds());
            if (!allowedModels.isEmpty() && !allowedModels.contains(gatewayModel)) return List.<SelectedChannel>of();
            List<ModelMapping> mappings = modelMappingMapper.selectList(new LambdaQueryWrapper<ModelMapping>()
                    .eq(ModelMapping::getGatewayModel, gatewayModel).eq(ModelMapping::getEnabled, 1));
            if (mappings.isEmpty()) return List.<SelectedChannel>of();
            Map<Long, Channel> channels = channelMapper.selectBatchIds(mappings.stream().map(ModelMapping::getChannelId).toList())
                    .stream().collect(Collectors.toMap(Channel::getId, channel -> channel));
            List<SelectedChannel> candidates = new ArrayList<>();
            for (ModelMapping mapping : mappings) {
                if (!allowedChannels.isEmpty() && !allowedChannels.contains(mapping.getChannelId())) continue;
                Channel channel = channels.get(mapping.getChannelId());
                // status: 1=CLOSED(正常) 2=HALF_OPEN(试探) 可被选；-1=OPEN(熔断) 0=禁用 跳过
                if (channel != null && channel.getStatus() != null
                        && (channel.getStatus() == 1 || channel.getStatus() == 2)) {
                    candidates.add(new SelectedChannel(channel, mapping.getUpstreamModel()));
                }
            }
            if (candidates.isEmpty()) return List.<SelectedChannel>of();
            return loadBalanceStrategy.order(candidates, gatewayModel);
        }).subscribeOn(Schedulers.boundedElastic())
                .flatMap(list -> list.isEmpty()
                        ? Mono.error(new GatewayException(404, "invalid_request_error", "model_not_found",
                                "No available channel for model: " + gatewayModel))
                        : Mono.just(list));
    }

    private static Set<String> stringScope(String value) {
        if (value == null || value.isBlank()) return Set.of();
        try { return Set.copyOf(JSON.readValue(value, new TypeReference<List<String>>() {})); }
        catch (Exception e) { log.warn("invalid allowedModels scope: {}", e.toString()); return Set.of(); }
    }

    private static Set<Long> longScope(String value) {
        if (value == null || value.isBlank()) return Set.of();
        try { return Set.copyOf(JSON.readValue(value, new TypeReference<List<Long>>() {})); }
        catch (Exception e) { log.warn("invalid allowedChannelIds scope: {}", e.toString()); return Set.of(); }
    }
}
