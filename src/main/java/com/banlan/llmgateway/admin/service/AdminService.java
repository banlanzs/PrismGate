package com.banlan.llmgateway.admin.service;

import com.banlan.llmgateway.admin.dto.UsageAggregate;
import com.banlan.llmgateway.infra.entity.AppUser;
import com.banlan.llmgateway.infra.entity.Channel;
import com.banlan.llmgateway.infra.entity.ModelMapping;
import com.banlan.llmgateway.infra.entity.UsageLog;
import com.banlan.llmgateway.infra.mapper.AppUserMapper;
import com.banlan.llmgateway.infra.mapper.ChannelMapper;
import com.banlan.llmgateway.infra.mapper.ModelMappingMapper;
import com.banlan.llmgateway.infra.mapper.UsageLogMapper;
import com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper;
import com.fasterxml.jackson.databind.JsonNode;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

/**
 * 管理后台服务: channel/user/usage CRUD.
 * 阻塞 DB 调用用 boundedElastic 包装 (与 AuthFilter/ChannelService 一致).
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class AdminService {

    private final ChannelMapper channelMapper;
    private final ModelMappingMapper modelMappingMapper;
    private final AppUserMapper appUserMapper;
    private final UsageLogMapper usageLogMapper;
    private final WebClient webClient;

    // ===== Channel =====

    public Mono<List<Channel>> listChannels() {
        return Mono.fromCallable(() -> channelMapper.selectList(null))
                .subscribeOn(Schedulers.boundedElastic());
    }

    public Mono<Channel> createChannel(Channel channel) {
        return Mono.fromCallable(() -> {
            channelMapper.insert(channel);
            return channel;
        }).subscribeOn(Schedulers.boundedElastic());
    }

    public Mono<Channel> updateChannel(Long id, Channel channel) {
        return Mono.fromCallable(() -> {
            channel.setId(id);
            channelMapper.updateById(channel);
            return channel;
        }).subscribeOn(Schedulers.boundedElastic());
    }

    public Mono<Void> deleteChannel(Long id) {
        return Mono.fromRunnable(() -> channelMapper.deleteById(id))
                .subscribeOn(Schedulers.boundedElastic()).then();
    }

    // ===== Model Mapping =====

    public Mono<List<ModelMapping>> listModelMappings() {
        return Mono.fromCallable(() -> modelMappingMapper.selectList(null))
                .subscribeOn(Schedulers.boundedElastic());
    }

    public Mono<ModelMapping> createModelMapping(ModelMapping mapping) {
        return Mono.fromCallable(() -> {
            modelMappingMapper.insert(mapping);
            return mapping;
        }).subscribeOn(Schedulers.boundedElastic());
    }

    public Mono<ModelMapping> updateModelMapping(Long id, ModelMapping mapping) {
        return Mono.fromCallable(() -> {
            mapping.setId(id);
            modelMappingMapper.updateById(mapping);
            return mapping;
        }).subscribeOn(Schedulers.boundedElastic());
    }

    public Mono<Void> deleteModelMapping(Long id) {
        return Mono.fromRunnable(() -> modelMappingMapper.deleteById(id))
                .subscribeOn(Schedulers.boundedElastic()).then();
    }

    /**
     * 从上游拉取模型列表. 直接传 baseUrl/apiKey/protocol.
     * URL 拼接:
     *   - OpenAI Chat/Responses: 用户输入通常是 https://api.example.com 或 https://api.example.com/v1
     *     自动拼 /v1/models
     *   - Anthropic Messages: 标准端点 /v1/models (参考 ccLoad)
     *   - Gemini: /v1beta/models
     */
    public Mono<List<String>> fetchUpstreamModels(String baseUrl, String apiKey, String protocol) {
        String cleanBase = baseUrl.replaceAll("/+$", "");
        String modelsUrl;
        if ("GEMINI".equals(protocol)) {
            modelsUrl = cleanBase + "/v1beta/models";
        } else if ("ANTHROPIC".equals(protocol)) {
            // Anthropic Messages 同样使用 /v1/models 拉取模型列表
            if (cleanBase.endsWith("/v1")) {
                modelsUrl = cleanBase + "/models";
            } else {
                modelsUrl = cleanBase + "/v1/models";
            }
        } else {
            // OPENAI_CHAT / OPENAI_RESPONSES
            if (cleanBase.endsWith("/v1")) {
                modelsUrl = cleanBase + "/models";
            } else {
                modelsUrl = cleanBase + "/v1/models";
            }
        }
        log.info("fetchUpstreamModels: GET {} (protocol={})", modelsUrl, protocol);
        return webClient.get()
                .uri(modelsUrl)
                .header("Authorization", "Bearer " + apiKey)
                .retrieve()
                .bodyToMono(JsonNode.class)
                .map(json -> {
                    List<String> models = new ArrayList<>();
                    JsonNode data = json.get("data");
                    if (data != null && data.isArray()) {
                        for (JsonNode m : data) {
                            String id = m.has("id") ? m.get("id").asText() : null;
                            if (id != null && !id.isBlank()) {
                                models.add(id);
                            }
                        }
                    }
                    log.info("fetchUpstreamModels: 拉取到 {} 个模型", models.size());
                    return (List<String>) models;
                })
                .onErrorResume(e -> {
                    log.warn("fetchUpstreamModels 失败: {}", e.getMessage());
                    return Mono.just(List.of());
                });
    }

    /**
     * 批量创建模型映射 (渠道保存时调用).
     */
    public Mono<Void> batchCreateModelMappings(Long channelId, List<ModelMapping> mappings) {
        return Mono.fromRunnable(() -> {
            for (ModelMapping m : mappings) {
                m.setChannelId(channelId);
                if (m.getEnabled() == null) {
                    m.setEnabled(1);
                }
                modelMappingMapper.insert(m);
            }
        }).subscribeOn(Schedulers.boundedElastic()).then();
    }

    // ===== User =====

    public Mono<List<AppUser>> listUsers() {
        return Mono.fromCallable(() -> appUserMapper.selectList(null))
                .subscribeOn(Schedulers.boundedElastic());
    }

    public Mono<AppUser> createUser(AppUser user) {
        return Mono.fromCallable(() -> {
            if (user.getApiKey() == null || user.getApiKey().isBlank()) {
                user.setApiKey("sk-" + UUID.randomUUID().toString().replace("-", ""));
            }
            if (user.getQuotaToken() == null) {
                user.setQuotaToken(1_000_000L);
            }
            if (user.getStatus() == null) {
                user.setStatus(1);
            }
            appUserMapper.insert(user);
            return user;
        }).subscribeOn(Schedulers.boundedElastic());
    }

    public Mono<AppUser> updateUser(Long id, AppUser user) {
        return Mono.fromCallable(() -> {
            user.setId(id);
            appUserMapper.updateById(user);
            return user;
        }).subscribeOn(Schedulers.boundedElastic());
    }

    public Mono<Void> deleteUser(Long id) {
        return Mono.fromRunnable(() -> appUserMapper.deleteById(id))
                .subscribeOn(Schedulers.boundedElastic()).then();
    }

    // ===== Usage =====

    /**
     * 用量查询: 按 userId/gatewayModel 过滤, 按 created_at 倒序, limit.
     * 参数为 null 时不过滤.
     */
    public Mono<List<UsageLog>> listUsage(Long userId, String gatewayModel, int limit) {
        return Mono.fromCallable(() -> {
            LambdaQueryWrapper<UsageLog> wrapper = new LambdaQueryWrapper<UsageLog>()
                    .orderByDesc(UsageLog::getCreatedAt);
            if (userId != null) {
                wrapper.eq(UsageLog::getUserId, userId);
            }
            if (gatewayModel != null && !gatewayModel.isBlank()) {
                wrapper.eq(UsageLog::getGatewayModel, gatewayModel);
            }
            wrapper.last("LIMIT " + Math.min(Math.max(limit, 1), 500));
            List<UsageLog> logs = usageLogMapper.selectList(wrapper);
            for (UsageLog usageLog : logs) {
                if (usageLog.getCreatedAt() != null) {
                    usageLog.setCreatedAt(usageLog.getCreatedAt()
                            .atOffset(ZoneOffset.UTC)
                            .withOffsetSameInstant(ZoneOffset.ofHours(8))
                            .toLocalDateTime());
                }
            }
            return logs;
        }).subscribeOn(Schedulers.boundedElastic());
    }

    public Mono<List<UsageAggregate>> aggregateByModel() {
        return Mono.fromCallable(usageLogMapper::aggregateByModel)
                .subscribeOn(Schedulers.boundedElastic());
    }

    public Mono<List<UsageAggregate>> aggregateByChannel() {
        return Mono.fromCallable(usageLogMapper::aggregateByChannel)
                .subscribeOn(Schedulers.boundedElastic());
    }

    public Mono<List<UsageAggregate>> aggregateByDay() {
        return Mono.fromCallable(usageLogMapper::aggregateByDay)
                .subscribeOn(Schedulers.boundedElastic());
    }
}
