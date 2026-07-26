package com.banlan.prismgate.core.service;

import com.banlan.prismgate.admin.dto.SelectedChannel;
import com.banlan.prismgate.core.router.LoadBalanceStrategy;
import com.banlan.prismgate.core.router.ScoringEngine;
import com.banlan.prismgate.gateway.exception.GatewayException;
import com.banlan.prismgate.gateway.filter.AuthFilter;
import com.banlan.prismgate.gateway.resilience.HealthService;
import com.banlan.prismgate.gateway.resilience.SettingService;
import com.banlan.prismgate.infra.entity.AppUser;
import com.banlan.prismgate.infra.entity.Channel;
import com.banlan.prismgate.infra.entity.ModelMapping;
import com.banlan.prismgate.infra.mapper.AppUserMapper;
import com.banlan.prismgate.infra.mapper.ChannelMapper;
import com.banlan.prismgate.infra.mapper.ModelMappingMapper;
import com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * 渠道选择服务 (design-schedule.md: 能力过滤 → 熔断排除 → 评分排序 → 探索).
 *
 * <h3>调度流水线</h3>
 * <ol>
 *   <li>按网关模型 + 用户 scope 过滤模型映射 → 候选渠道池</li>
 *   <li>剔除熔断 (status=-1) 和禁用 (status=0) 渠道</li>
 *   <li>ScoringEngine 多因子评分排序（成功率/延迟或TTFT/并发利用率）</li>
 *   <li>探索机制：定期给低流量健康渠道加分</li>
 * </ol>
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class ChannelService {
    private static final ObjectMapper JSON = new ObjectMapper();
    private final ModelMappingMapper modelMappingMapper;
    private final ChannelMapper channelMapper;
    private final AppUserMapper appUserMapper;
    private final LoadBalanceStrategy loadBalanceStrategy;
    private final ScoringEngine scoringEngine;
    private final SettingService settingService;

    /** 是否启用新版 ScoringEngine 排序（关闭时回退到 LoadBalanceStrategy）。 */
    @Value("${gateway.schedule.scoring.enabled:true}")
    private boolean scoringEnabled;

    private boolean isCircuitBreakerEnabled() {
        return settingService == null
                || settingService.getBool(HealthService.CIRCUIT_BREAKER_ENABLED_KEY, true);
    }

    /** 熔断开: 1/2；熔断关: 1/2/-1；始终排除 0。 */
    private boolean isSelectableStatus(Integer status) {
        if (status == null) return false;
        if (status == 1 || status == 2) return true;
        return !isCircuitBreakerEnabled() && status == -1;
    }

    // ============================================================
    // 单渠道选择（测试场/指定渠道用）
    // ============================================================

    public Mono<SelectedChannel> selectByModel(String gatewayModel) {
        return selectByModel(gatewayModel, null, false);
    }

    public Mono<SelectedChannel> selectByModel(String gatewayModel, Long userId) {
        return selectByModel(gatewayModel, userId, false);
    }

    /** 返回评分排序后的首选渠道。 */
    public Mono<SelectedChannel> selectByModel(String gatewayModel, Long userId, boolean streaming) {
        return listCandidates(gatewayModel, userId, streaming)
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
                    || !isSelectableStatus(channel.getStatus())
                    || channel.isImageChannel()) {
                return null;
            }
            return new SelectedChannel(channel, mapping.getUpstreamModel());
        }).subscribeOn(Schedulers.boundedElastic())
                .flatMap(selected -> selected == null
                        ? Mono.error(new GatewayException(404, "invalid_request_error", "channel_model_not_found",
                                "No available model mapping for the requested channel",
                                "channel_model_not_found channelId=" + channelId))
                        : Mono.just(selected));
    }

    /**
     * 生图渠道候选：仅 protocol/provider=IMAGE，按模型映射 + 用户 scope 过滤。
     * 不参与对话 Scoring 的流式 TTFT 维度，按非流式评分排序。
     */
    public Mono<List<SelectedChannel>> listImageCandidates(String gatewayModel, Long userId) {
        return Mono.deferContextual(context -> {
            AppUser authenticatedUser = context.hasKey(AuthFilter.USER_CONTEXT_KEY)
                    ? context.get(AuthFilter.USER_CONTEXT_KEY)
                    : null;
            return Mono.fromCallable(() -> {
                AppUser user = authenticatedUser != null && Objects.equals(authenticatedUser.getId(), userId)
                        ? authenticatedUser
                        : (userId == null ? null : appUserMapper.selectById(userId));
                Set<String> allowedModels = stringScope(user == null ? null : user.getAllowedModels());
                Set<Long> allowedChannels = longScope(user == null ? null : user.getAllowedChannelIds());
                if (!allowedModels.isEmpty() && !allowedModels.contains(gatewayModel)) {
                    return List.<SelectedChannel>of();
                }

                List<ModelMapping> mappings = modelMappingMapper.selectList(new LambdaQueryWrapper<ModelMapping>()
                        .eq(ModelMapping::getGatewayModel, gatewayModel).eq(ModelMapping::getEnabled, 1));
                if (mappings.isEmpty()) return List.<SelectedChannel>of();

                Map<Long, Channel> channels = channelMapper.selectBatchIds(
                                mappings.stream().map(ModelMapping::getChannelId).toList())
                        .stream().collect(Collectors.toMap(Channel::getId, channel -> channel));

                List<SelectedChannel> candidates = new ArrayList<>();
                for (ModelMapping mapping : mappings) {
                    if (!allowedChannels.isEmpty() && !allowedChannels.contains(mapping.getChannelId())) continue;
                    Channel channel = channels.get(mapping.getChannelId());
                    if (channel != null && isSelectableStatus(channel.getStatus())
                            && channel.isImageChannel()) {
                        candidates.add(new SelectedChannel(channel, mapping.getUpstreamModel()));
                    }
                }
                if (candidates.isEmpty()) return List.<SelectedChannel>of();
                if (scoringEnabled) {
                    return scoringEngine.rank(candidates, false);
                }
                return loadBalanceStrategy.order(candidates, gatewayModel);
            }).subscribeOn(Schedulers.boundedElastic());
        }).flatMap(list -> list.isEmpty()
                ? Mono.error(new GatewayException(404, "invalid_request_error", "model_not_found",
                        "No available channel for the requested model",
                        "no image channel for model=" + gatewayModel))
                : Mono.just(list));
    }

    /**
     * 指定生图渠道：要求 IMAGE 协议；优先 model_mapping，否则 channel.models 命中则上游=网关名。
     */
    public Mono<SelectedChannel> selectImageChannel(Long channelId, String gatewayModel) {
        return Mono.fromCallable(() -> {
            Channel channel = channelMapper.selectById(channelId);
            if (channel == null) return null;
            if (!channel.isImageChannel()) {
                throw new GatewayException(400, "invalid_request_error", "not_image_channel",
                        "requested channel is not an image provider",
                        "not_image_channel channelId=" + channelId);
            }
            if (!isSelectableStatus(channel.getStatus())) {
                throw new GatewayException(400, "invalid_request_error", "channel_disabled",
                        "requested channel is not available",
                        "channel_disabled channelId=" + channelId);
            }
            ModelMapping mapping = modelMappingMapper.selectOne(new LambdaQueryWrapper<ModelMapping>()
                    .eq(ModelMapping::getChannelId, channelId)
                    .eq(ModelMapping::getGatewayModel, gatewayModel)
                    .eq(ModelMapping::getEnabled, 1));
            if (mapping != null && mapping.getUpstreamModel() != null && !mapping.getUpstreamModel().isBlank()) {
                return new SelectedChannel(channel, mapping.getUpstreamModel().trim());
            }
            if (channelModelsContain(channel, gatewayModel)) {
                return new SelectedChannel(channel, gatewayModel);
            }
            return new SelectedChannel(channel, gatewayModel);
        }).subscribeOn(Schedulers.boundedElastic())
                .flatMap(selected -> selected == null
                        ? Mono.error(new GatewayException(404, "invalid_request_error", "channel_not_found",
                                "requested channel is not available",
                                "channel_not_found channelId=" + channelId))
                        : Mono.just(selected));
    }

    private static boolean channelModelsContain(Channel channel, String model) {
        if (channel == null || model == null || channel.getModels() == null || channel.getModels().isBlank()) {
            return false;
        }
        try {
            List<String> models = JSON.readValue(channel.getModels(), new TypeReference<List<String>>() {});
            return models != null && models.stream().anyMatch(model::equals);
        } catch (Exception e) {
            return false;
        }
    }

    // ============================================================
    // 候选列表（核心调度）
    // ============================================================

    /** @deprecated 使用 {@link #listCandidates(String, Long, boolean)} */
    @Deprecated
    public Mono<List<SelectedChannel>> listCandidates(String gatewayModel, Long userId) {
        return listCandidates(gatewayModel, userId, false);
    }

    /**
     * 返回按综合得分降序排列的候选渠道列表（ChatService 失败时按序 failover）。
     * <p>
     * 仅 status=1(CLOSED) 或 2(HALF_OPEN) 的渠道进入候选。
     *
     * @param gatewayModel 网关模型名
     * @param userId       用户 ID（可选，用于 scope 过滤）
     * @param streaming    true=流式请求（评分侧重 TTFT），false=非流式（评分侧重总延迟）
     */
    public Mono<List<SelectedChannel>> listCandidates(String gatewayModel, Long userId, boolean streaming) {
        return Mono.deferContextual(context -> {
            AppUser authenticatedUser = context.hasKey(AuthFilter.USER_CONTEXT_KEY)
                    ? context.get(AuthFilter.USER_CONTEXT_KEY)
                    : null;
            return Mono.fromCallable(() -> {
                // 1. 用户 scope 过滤
                AppUser user = authenticatedUser != null && Objects.equals(authenticatedUser.getId(), userId)
                        ? authenticatedUser
                        : (userId == null ? null : appUserMapper.selectById(userId));
                Set<String> allowedModels = stringScope(user == null ? null : user.getAllowedModels());
                Set<Long> allowedChannels = longScope(user == null ? null : user.getAllowedChannelIds());
                if (!allowedModels.isEmpty() && !allowedModels.contains(gatewayModel)) return List.<SelectedChannel>of();

                // 2. 模型映射 → 候选渠道池
                List<ModelMapping> mappings = modelMappingMapper.selectList(new LambdaQueryWrapper<ModelMapping>()
                        .eq(ModelMapping::getGatewayModel, gatewayModel).eq(ModelMapping::getEnabled, 1));
                if (mappings.isEmpty()) return List.<SelectedChannel>of();

                Map<Long, Channel> channels = channelMapper.selectBatchIds(
                        mappings.stream().map(ModelMapping::getChannelId).toList())
                        .stream().collect(Collectors.toMap(Channel::getId, channel -> channel));

                List<SelectedChannel> candidates = new ArrayList<>();
                for (ModelMapping mapping : mappings) {
                    if (!allowedChannels.isEmpty() && !allowedChannels.contains(mapping.getChannelId())) continue;
                    Channel channel = channels.get(mapping.getChannelId());
                    // status: 1/2 可选；熔断关时 -1 也可选；0=禁用 跳过
                    // 生图渠道不参与对话调度（baseUrl 为完整端点，无 chat egressPath）
                    if (channel != null && isSelectableStatus(channel.getStatus())
                            && !channel.isImageChannel()) {
                        candidates.add(new SelectedChannel(channel, mapping.getUpstreamModel()));
                    }
                }
                if (candidates.isEmpty()) return List.<SelectedChannel>of();

                // 3. 评分排序：优先用 ScoringEngine，回退到 LoadBalanceStrategy
                if (scoringEnabled) {
                    return scoringEngine.rank(candidates, streaming);
                }
                return loadBalanceStrategy.order(candidates, gatewayModel);
            }).subscribeOn(Schedulers.boundedElastic());
        })
                .flatMap(list -> list.isEmpty()
                        ? Mono.error(new GatewayException(404, "invalid_request_error", "model_not_found",
                                "No available channel for the requested model",
                                "no chat channel for model=" + gatewayModel))
                        : Mono.just(list));
    }

    // ============================================================
    // scope 解析
    // ============================================================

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
