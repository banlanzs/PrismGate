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

    /** 按令牌范围筛选模型和渠道后再负载均衡；空范围表示不限制。 */
    public Mono<SelectedChannel> selectByModel(String gatewayModel, Long userId) {
        return Mono.fromCallable(() -> {
            AppUser user = userId == null ? null : appUserMapper.selectById(userId);
            Set<String> allowedModels = stringScope(user == null ? null : user.getAllowedModels());
            Set<Long> allowedChannels = longScope(user == null ? null : user.getAllowedChannelIds());
            if (!allowedModels.isEmpty() && !allowedModels.contains(gatewayModel)) return null;
            List<ModelMapping> mappings = modelMappingMapper.selectList(new LambdaQueryWrapper<ModelMapping>()
                    .eq(ModelMapping::getGatewayModel, gatewayModel).eq(ModelMapping::getEnabled, 1));
            if (mappings.isEmpty()) return null;
            Map<Long, Channel> channels = channelMapper.selectBatchIds(mappings.stream().map(ModelMapping::getChannelId).toList())
                    .stream().collect(Collectors.toMap(Channel::getId, channel -> channel));
            List<SelectedChannel> candidates = new ArrayList<>();
            for (ModelMapping mapping : mappings) {
                if (!allowedChannels.isEmpty() && !allowedChannels.contains(mapping.getChannelId())) continue;
                Channel channel = channels.get(mapping.getChannelId());
                if (channel != null && channel.getStatus() != null && (channel.getStatus() == 1 || channel.getStatus() == 2)) {
                    candidates.add(new SelectedChannel(channel, mapping.getUpstreamModel()));
                }
            }
            return candidates.isEmpty() ? null : loadBalanceStrategy.select(candidates, gatewayModel);
        }).subscribeOn(Schedulers.boundedElastic()).switchIfEmpty(Mono.error(new GatewayException(404,
                "invalid_request_error", "model_not_found", "No available channel for model: " + gatewayModel)));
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