package com.banlan.prismgate.admin.service;

import com.banlan.prismgate.admin.dto.UsageAggregate;
import com.banlan.prismgate.admin.dto.UsageLogSummary;
import com.banlan.prismgate.admin.dto.UserCostAggregate;
import com.banlan.prismgate.infra.entity.AppUser;
import com.banlan.prismgate.infra.entity.Channel;
import com.banlan.prismgate.infra.entity.ChannelKey;
import com.banlan.prismgate.infra.entity.DebugLog;
import com.banlan.prismgate.infra.entity.ModelMapping;
import com.banlan.prismgate.infra.entity.UsageLog;
import com.banlan.prismgate.infra.mapper.AppUserMapper;
import com.banlan.prismgate.infra.mapper.ChannelKeyMapper;
import com.banlan.prismgate.infra.mapper.ChannelMapper;
import com.banlan.prismgate.core.router.ChannelKeyService;
import com.banlan.prismgate.infra.mapper.DebugLogMapper;
import com.banlan.prismgate.infra.mapper.ModelMappingMapper;
import com.banlan.prismgate.infra.mapper.UsageLogMapper;
import com.banlan.prismgate.gateway.filter.AuthFilter;
import com.banlan.prismgate.gateway.exception.GatewayException;
import com.banlan.prismgate.gateway.resilience.HealthService;
import com.banlan.prismgate.gateway.resilience.SettingService;
import com.banlan.prismgate.gateway.resilience.ConcurrencyGuard;
import com.banlan.prismgate.gateway.resilience.RateLimiter;
import com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import com.banlan.prismgate.infra.config.WebClientProvider;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.math.BigDecimal;
import java.net.URI;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.function.Supplier;
import java.util.stream.Collectors;

/**
 * 管理后台服务: channel/user/usage CRUD.
 * 阻塞 DB 调用用 boundedElastic 包装 (与 AuthFilter/ChannelService 一致).
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class AdminService {

    private static final ObjectMapper JSON = new ObjectMapper().findAndRegisterModules();
    public static final long MAX_QUOTA_TOKEN = 1_000_000_000_000L;
    public static final long MAX_QUOTA_REQUESTS = 1_000_000_000L;

    private final ChannelMapper channelMapper;
    private final ModelMappingMapper modelMappingMapper;
    private final AppUserMapper appUserMapper;
    private final UsageLogMapper usageLogMapper;
    private final DebugLogMapper debugLogMapper;
    private final SettingService settingService;
    private final WebClient webClient;
    private final AuthFilter authFilter; // 缓存失效通知；测试中可为 null
    private final ChannelKeyMapper channelKeyMapper;   // W14
    private final ChannelKeyService channelKeyService;  // W14

    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private HealthService healthService;

    // 代理配置持有者；Spring 注入，测试可为 null（此时按“未启用代理”处理）
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private WebClientProvider webClientProvider;
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private ConcurrencyGuard concurrencyGuard;
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private RateLimiter rateLimiter;
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.banlan.prismgate.gateway.resilience.TokenPolicyService tokenPolicyService;
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.banlan.prismgate.core.service.LogService logService;

    // 管理后台聚合查询缓存（15s TTL，减少单核下切页面时的重复 SQL 开销）
    private final Cache<String, Object> statsCache = Caffeine.newBuilder()
            .maximumSize(64)
            .expireAfterWrite(Duration.ofSeconds(15))
            .build();

    /** 管理台聚合查询并发信号量：限制同时执行的聚合 SQL 数，防止仪表盘/用量页 Mono.zip
     *  的 7 条聚合同时打满连接池。超过上限时排队等待（非直接拒绝）。 */
    private final java.util.concurrent.Semaphore adminQuerySemaphore =
            new java.util.concurrent.Semaphore(4);

    /** 包装管理查询：获取信号量许可 → 执行 → 释放。超时 5s 未获取则降级放行（排队不阻塞）。 */
    private <T> Mono<T> withAdminBudget(Supplier<Mono<T>> query) {
        return Mono.defer(() -> {
            boolean acquired = false;
            try {
                acquired = adminQuerySemaphore.tryAcquire(5, java.util.concurrent.TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                acquired = false;
            }
            final boolean held = acquired;
            return query.get().doFinally(sig -> { if (held) adminQuerySemaphore.release(); });
        });
    }

    @SuppressWarnings("unchecked")
    private <T> Mono<T> cachedStats(String key, Supplier<Mono<T>> loader) {
        T hit = (T) statsCache.getIfPresent(key);
        if (hit != null) return Mono.just(hit);
        return loader.get().doOnNext(val -> statsCache.put(key, val));
    }

    // ===== Channel =====

    public Mono<List<Channel>> listChannels() {
        return Mono.fromCallable(() -> {
                    List<Channel> channels = channelMapper.selectList(null);
                    Map<Long, List<String>> mappedModels = modelMappingMapper.selectList(null).stream()
                            .filter(m -> m.getChannelId() != null && m.getUpstreamModel() != null
                                    && !m.getUpstreamModel().isBlank())
                            .collect(Collectors.groupingBy(
                                    ModelMapping::getChannelId,
                                    Collectors.mapping(ModelMapping::getUpstreamModel,
                                            Collectors.collectingAndThen(Collectors.toList(), values ->
                                                    values.stream().distinct().toList()))));
                    // 批量加载各渠道的 Key 列表（消除逐渠道 N+1 查询）
                    java.util.Set<Long> channelIds = channels.stream()
                            .map(Channel::getId).collect(Collectors.toSet());
                    java.util.Map<Long, List<ChannelKey>> keysByChannel = channelKeyService.listByChannelIds(channelIds);
                    for (Channel channel : channels) {
                        if ((channel.getModels() == null || channel.getModels().isBlank())
                                && mappedModels.containsKey(channel.getId())) {
                            channel.setModels(toJson(mappedModels.get(channel.getId())));
                            Channel repair = new Channel();
                            repair.setId(channel.getId());
                            repair.setModels(channel.getModels());
                            channelMapper.updateById(repair);
                        }
                        channel.setApiKey(maskSecret(channel.getApiKey()));
                        // W14: 用批量加载的 key 列表替代逐条查询
                        List<ChannelKey> keys = keysByChannel.getOrDefault(channel.getId(), List.of());
                        List<ChannelKey> safe = new ArrayList<>();
                        for (ChannelKey k : keys) {
                            ChannelKey s = new ChannelKey();
                            s.setId(k.getId());
                            s.setKeyIndex(k.getKeyIndex());
                            s.setStatus(k.getStatus());
                            s.setFailCount(k.getFailCount());
                            s.setOpenCount(k.getOpenCount());
                            safe.add(s);
                        }
                        channel.setKeys(safe);
                    }
                    return channels;
                })
                .subscribeOn(Schedulers.boundedElastic());
    }

    /**
     * 获取单个渠道的未脱敏 API Key（供前端复制按钮使用）.
     */
    public Mono<String> getChannelApiKey(Long channelId) {
        return Mono.fromCallable(() -> resolveAnyKeyValue(channelId))
                .subscribeOn(Schedulers.boundedElastic());
    }

    public Mono<Channel> createChannel(Channel channel) {
        return Mono.fromCallable(() -> {
            prepareChannelForSave(channel);
            // 表单 apiKey 支持多行: 每行一条, 首条写入 channel.apiKey (fallback), 全部写入 channel_key
            List<String> keys = splitApiKeys(channel.getApiKey());
            channel.setApiKey(keys.isEmpty() ? null : keys.get(0));
            channelMapper.insert(channel);
            for (String key : keys) {
                channelKeyService.addKey(channel.getId(), key);
            }
            return channel;
        }).subscribeOn(Schedulers.boundedElastic());
    }

    public Mono<Channel> copyChannel(Long sourceChannelId, Channel channel) {
        return Mono.fromCallable(() -> {
            Channel source = channelMapper.selectById(sourceChannelId);
            if (source == null) {
                throw new GatewayException(
                        404, "invalid_request_error", "channel_not_found",
                        "source channel not found");
            }
            channel.setId(null);
            prepareChannelForSave(channel);
            List<String> formKeys = splitApiKeys(channel.getApiKey());
            if (formKeys.isEmpty()) {
                // 留空: 复制源渠道 channel.apiKey + 全部 channel_key
                channel.setApiKey(source.getApiKey());
                channelMapper.insert(channel);
                List<ChannelKey> sourceKeys = channelKeyService.listByChannel(sourceChannelId);
                if (sourceKeys.isEmpty() && source.getApiKey() != null && !source.getApiKey().isBlank()) {
                    channelKeyService.addKey(channel.getId(), source.getApiKey());
                } else {
                    for (ChannelKey sk : sourceKeys) {
                        if (sk.getKeyValue() != null && !sk.getKeyValue().isBlank()) {
                            channelKeyService.addKey(channel.getId(), sk.getKeyValue());
                        }
                    }
                }
            } else {
                channel.setApiKey(formKeys.get(0));
                channelMapper.insert(channel);
                for (String key : formKeys) {
                    channelKeyService.addKey(channel.getId(), key);
                }
            }
            return channel;
        }).subscribeOn(Schedulers.boundedElastic());
    }

    public Mono<Channel> updateChannel(Long id, Channel channel) {
        return Mono.fromCallable(() -> {
            channel.setId(id);
            prepareChannelForSave(channel);
            // 编辑弹窗多 Key 走独立 JSON API; 此处 apiKey 非空时视为「追加新 Key」(兼容旧单行提交)
            List<String> newKeys = splitApiKeys(channel.getApiKey());
            if (newKeys.isEmpty()) {
                channel.setApiKey(null); // MyBatis-Plus 默认 null 字段不更新, 保留原 apiKey
            } else {
                channel.setApiKey(newKeys.get(0)); // 同步 fallback 字段为首条
                for (String key : newKeys) {
                    channelKeyService.addKey(id, key);
                }
            }
            if (channel.getModels() != null && channel.getModels().isBlank()) {
                channel.setModels(null);
            }
            channelMapper.updateById(channel);
            return channel;
        }).subscribeOn(Schedulers.boundedElastic());
    }

    /** 把表单 apiKey (单行或多行) 拆成非空 key 列表. */
    private static List<String> splitApiKeys(String raw) {
        List<String> out = new ArrayList<>();
        if (raw == null || raw.isBlank()) return out;
        for (String line : raw.split("\\r?\\n")) {
            String t = line.trim();
            if (!t.isEmpty()) out.add(t);
        }
        return out;
    }

    // ===== W14: ChannelKey CRUD =====

    /** 列出某 channel 的所有 key (含禁用/熔断). 供管理后台 UI. */
    public java.util.List<ChannelKey> listChannelKeys(Long channelId) {
        return channelKeyService.listByChannel(channelId);
    }

    /** 多 Key 批量新增. rawKeys 每行一个, 跳过空行. */
    public java.util.List<Long> addKeys(Long channelId, java.util.List<String> rawKeys) {
        java.util.List<Long> ids = new java.util.ArrayList<>();
        for (String raw : rawKeys) {
            if (raw == null) continue;
            String trimmed = raw.trim();
            if (trimmed.isEmpty()) continue;
            ids.add(channelKeyService.addKey(channelId, trimmed));
        }
        return ids;
    }

    /** 切换 key 启用/禁用. */
    public void setKeyEnabled(Long keyId, boolean enabled) {
        channelKeyService.markEnabled(keyId, enabled);
    }

    /**
     * 清除单渠道熔断：渠道 + 其下全部 Key 的 -1/2 → 1；不碰 status=0。
     */
    public Map<String, Object> resetChannelCircuit(Long channelId) {
        int channelRows = healthService == null ? 0 : healthService.resetCircuit(channelId);
        int keyRows = channelKeyService.resetCircuitByChannel(channelId);
        return Map.of("ok", true, "channelId", channelId, "channelRows", channelRows, "keyRows", keyRows);
    }

    /** 全库清除渠道与 Key 熔断态。 */
    public Map<String, Object> resetAllCircuits() {
        int channelRows = healthService == null ? 0 : healthService.resetAllCircuits();
        int keyRows = channelKeyService.resetAllCircuits();
        return Map.of("ok", true, "channelRows", channelRows, "keyRows", keyRows);
    }

    /** 物理删除单 key. */
    public void removeKey(Long keyId) {
        channelKeyService.removeKey(keyId);
    }

    /**
     * 取单 key 完整值 (仅 admin AJAX 用). 返回完整明文, 走 LRU 缓存防频繁读取.
     * 复制按钮场景, 与原有 getChannelApiKey 一致.
     */
    public String getChannelKeyValue(Long keyId) {
        return channelKeyService.findById(keyId).map(ChannelKey::getKeyValue).orElse(null);
    }

    public Mono<Channel> updateChannelStatus(Long id, Integer status) {
        if (status == null || (status != 0 && status != 1)) {
            return Mono.error(new GatewayException(
                    400, "invalid_request_error", "invalid_channel_status",
                    "status must be 0 or 1"));
        }
        return Mono.fromCallable(() -> {
            Channel channel = new Channel();
            channel.setId(id);
            channel.setStatus(status);
            channelMapper.updateById(channel);
            return channel;
        }).subscribeOn(Schedulers.boundedElastic());
    }

    public Mono<Void> deleteChannel(Long id) {
        return Mono.fromRunnable(() -> {
            // model_mapping 无 FK CASCADE，删渠道时必须一并清掉，否则令牌编辑/可选模型仍残留孤儿映射
            modelMappingMapper.delete(new LambdaQueryWrapper<ModelMapping>()
                    .eq(ModelMapping::getChannelId, id));
            channelMapper.deleteById(id);
        }).subscribeOn(Schedulers.boundedElastic()).then();
    }

    public Mono<Integer> clearUsageLogs() {
        return Mono.fromCallable(() -> {
            int deleted = usageLogMapper.delete(null);
            settingService.set("request_log_last_cleared_at",
                    LocalDateTime.now(ZoneOffset.UTC).toString());
            return deleted;
        }).subscribeOn(Schedulers.boundedElastic());
    }

    private static String normalizeBaseUrl(String baseUrl) {
        return normalizeBaseUrl(baseUrl, false);
    }

    /**
     * 规范化 baseUrl。
     * <ul>
     *   <li>对话协议：去掉末尾 /v1、/v1beta（egressPath 会自带版本前缀）</li>
     *   <li>生图渠道：仅去空白与尾斜杠，保留完整端点路径（用户自填完整 URL）</li>
     * </ul>
     */
    private static String normalizeBaseUrl(String baseUrl, boolean imageChannel) {
        if (baseUrl == null) return null;
        String value = baseUrl.trim().replaceAll("(?<!:)/{2,}", "/").replaceAll("/+$", "");
        if (imageChannel) {
            return value;
        }
        return value.replaceAll("(?i)/(v1beta|v1)+$", "");
    }

    private static boolean isImageChannel(Channel channel) {
        if (channel == null) return false;
        return channel.isImageChannel()
                || Channel.PROVIDER_IMAGE.equalsIgnoreCase(channel.getProviderType())
                || Channel.PROTOCOL_IMAGE.equalsIgnoreCase(channel.getProtocol());
    }

    /** 保存前：生图渠道强制 protocol=IMAGE，baseUrl 按类型规范化。 */
    private void prepareChannelForSave(Channel channel) {
        if (channel == null) return;
        if (Channel.PROVIDER_IMAGE.equalsIgnoreCase(channel.getProviderType())) {
            channel.setProviderType(Channel.PROVIDER_IMAGE);
            channel.setProtocol(Channel.PROTOCOL_IMAGE);
        }
        channel.setBaseUrl(normalizeBaseUrl(channel.getBaseUrl(), isImageChannel(channel)));
    }

    // ===== Model Mapping =====

    /** 按渠道分组的完整模型映射（渠道编辑回显 + 列表展示用，保留 gateway↔upstream 完整关系，支持一个上游对多个对外名）。 */
    public Mono<Map<Long, List<ModelMapping>>> mappingsByChannel() {
        return Mono.fromCallable(() -> {
            Set<Long> existingChannelIds = channelMapper.selectList(null).stream()
                    .map(Channel::getId)
                    .filter(Objects::nonNull)
                    .collect(Collectors.toSet());
            return modelMappingMapper.selectList(null).stream()
                    .filter(m -> m.getChannelId() != null && existingChannelIds.contains(m.getChannelId()))
                    .collect(Collectors.groupingBy(ModelMapping::getChannelId));
        }).subscribeOn(Schedulers.boundedElastic());
    }

    /** 当前仍存在渠道上的对外模型名（令牌编辑可选模型；排除已删渠道的孤儿映射）。 */
    public Mono<List<String>> listActiveGatewayModels() {
        return mappingsByChannel().map(map -> map.values().stream()
                .flatMap(List::stream)
                .map(ModelMapping::getGatewayModel)
                .filter(value -> value != null && !value.isBlank())
                .distinct()
                .sorted()
                .toList());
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
        return fetchUpstreamModels(baseUrl, apiKey, protocol, null);
    }

    /**
     * @param modelsPath 自定义模型列表路径，如 /v1/models 或 /models；为 null 时按协议取默认值
     */
    public Mono<List<String>> fetchUpstreamModels(String baseUrl, String apiKey, String protocol, String modelsPath) {
        // SSRF 防护移入 Mono 链内，保证异常走调用方的 onErrorResume（Codex P2 修复）
        // DNS 解析是阻塞的，必须放 boundedElastic
        return Mono.fromRunnable(() -> {
                    // 启用代理后流量经用户代理出口，目标 IP 由代理解析（Clash fake-ip 等场景），
                    // 此处不再做内网 IP 段校验，避免把经代理可达的公网地址误杀。
                    if (webClientProvider == null || !webClientProvider.isProxyEnabled()) {
                        com.banlan.prismgate.gateway.security.UrlSafetyValidator.validate(baseUrl);
                    }
                })
                .subscribeOn(Schedulers.boundedElastic())
                .then(Mono.defer(() -> {
                    // 拉取模型列表的路径：未指定时 OpenAI/Anthropic 用 /v1/models，Gemini 用 /v1beta/models
                    String effectivePath = modelsPath != null && !modelsPath.isBlank()
                            ? modelsPath
                            : ("GEMINI".equals(protocol) ? "/v1beta/models" : "/v1/models");
                    String modelsUrl = baseUrl.replaceAll("/+$", "") + effectivePath;
                    String requestUrl = "GEMINI".equals(protocol)
                            ? modelsUrl + "?key=" + URLEncoder.encode(apiKey, StandardCharsets.UTF_8)
                            : modelsUrl;
                    log.info("fetchUpstreamModels: GET {} (protocol={})", modelsUrl, protocol);
                    // 拉取模型是管理配置操作，不写入 usage_log（仅代理/测试场/渠道测试记请求日志）
                    return webClient.get()
                            .uri(URI.create(requestUrl))
                            .headers(headers -> {
                                if ("ANTHROPIC".equals(protocol)) {
                                    headers.set("x-api-key", apiKey);
                                    headers.setBearerAuth(apiKey);
                                    headers.set("anthropic-version", "2023-06-01");
                                } else if (!"GEMINI".equals(protocol)) {
                                    headers.setBearerAuth(apiKey);
                                }
                            })
                            .retrieve()
                            .bodyToMono(JsonNode.class)
                            .map(json -> {
                                List<String> models = new ArrayList<>();
                                JsonNode entries = "GEMINI".equals(protocol) ? json.get("models") : json.get("data");
                                if (entries != null && entries.isArray()) {
                                    for (JsonNode entry : entries) {
                                        String model = extractModelName(entry);
                                        if (model != null && !model.isBlank() && !models.contains(model)) {
                                            models.add(model);
                                        }
                                    }
                                }
                                log.info("fetchUpstreamModels: 拉取到 {} 个模型", models.size());
                                return (List<String>) models;
                            });
                }));
    }

    private static String extractModelName(JsonNode entry) {
        String model = null;
        if (entry.isTextual()) {
            model = entry.asText();
        } else if (entry.hasNonNull("id")) {
            model = entry.get("id").asText();
        } else if (entry.hasNonNull("name")) {
            model = entry.get("name").asText();
        }
        if (model != null && model.startsWith("models/")) {
            return model.substring("models/".length());
        }
        return model;
    }

    /** 编辑渠道时允许 Key 留空，改用数据库中该渠道已保存的原 Key。 */
    public Mono<List<String>> fetchUpstreamModels(Long channelId, String baseUrl,
                                                   String apiKey, String protocol) {
        return fetchUpstreamModels(channelId, baseUrl, apiKey, protocol, null);
    }

    public Mono<List<String>> fetchUpstreamModels(Long channelId, String baseUrl,
                                                   String apiKey, String protocol, String modelsPath) {
        if (apiKey != null && !apiKey.isBlank()) {
            // 多行时取首条
            List<String> keys = splitApiKeys(apiKey);
            return fetchUpstreamModels(baseUrl, keys.isEmpty() ? apiKey.trim() : keys.get(0), protocol, modelsPath);
        }
        if (channelId == null) {
            return Mono.just(List.of());
        }
        return Mono.fromCallable(() -> resolveAnyKeyValue(channelId))
                .subscribeOn(Schedulers.boundedElastic())
                .flatMap(resolved -> {
                    if (resolved == null || resolved.isBlank()) {
                        return Mono.just(List.of());
                    }
                    return fetchUpstreamModels(baseUrl, resolved, protocol, modelsPath);
                });
    }

    /**
     * 解析渠道可用 Key: 与运行时 KeySelector 一致 — 优先 channel_key 池，空池才 fallback channel.apiKey。
     * 避免「Key 池已换新 Key，但 channel.apiKey 仍是旧值」导致拉取模型 401。
     */
    private String resolveAnyKeyValue(Long channelId) {
        List<ChannelKey> enabled = channelKeyService.listEnabled(channelId);
        if (!enabled.isEmpty() && enabled.get(0).getKeyValue() != null
                && !enabled.get(0).getKeyValue().isBlank()) {
            return enabled.get(0).getKeyValue();
        }
        List<ChannelKey> all = channelKeyService.listByChannel(channelId);
        if (!all.isEmpty() && all.get(0).getKeyValue() != null
                && !all.get(0).getKeyValue().isBlank()) {
            return all.get(0).getKeyValue();
        }
        Channel channel = channelMapper.selectById(channelId);
        if (channel != null && channel.getApiKey() != null && !channel.getApiKey().isBlank()) {
            return channel.getApiKey();
        }
        return null;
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
            List<String> models = mappings.stream()
                    .map(ModelMapping::getUpstreamModel)
                    .filter(value -> value != null && !value.isBlank())
                    .distinct()
                    .toList();
            if (!models.isEmpty()) {
                Channel channel = new Channel();
                channel.setId(channelId);
                channel.setModels(toJson(models));
                channelMapper.updateById(channel);
            }
        }).subscribeOn(Schedulers.boundedElastic()).then();
    }

    /** 编辑渠道保存模型时，用当前勾选结果替换该渠道的模型映射；并同步 channel.models 避免列表展示丢失。 */
    public Mono<Void> replaceModelMappings(Long channelId, List<ModelMapping> mappings) {
        return Mono.fromRunnable(() -> {
            modelMappingMapper.delete(new LambdaQueryWrapper<ModelMapping>()
                    .eq(ModelMapping::getChannelId, channelId));
            for (ModelMapping mapping : mappings) {
                mapping.setChannelId(channelId);
                if (mapping.getEnabled() == null) {
                    mapping.setEnabled(1);
                }
                modelMappingMapper.insert(mapping);
            }
            List<String> models = mappings.stream()
                    .map(ModelMapping::getUpstreamModel)
                    .filter(value -> value != null && !value.isBlank())
                    .distinct()
                    .toList();
            // 空列表也写回 "[]"：删空后若不更新，channel.models 会保留旧值，且 listChannels 会从残留映射回填复活
            Channel channel = new Channel();
            channel.setId(channelId);
            channel.setModels(models.isEmpty() ? "[]" : toJson(models));
            channelMapper.updateById(channel);
        }).subscribeOn(Schedulers.boundedElastic()).then();
    }

    private static String toJson(List<String> values) {
        try {
            return JSON.writeValueAsString(values);
        } catch (Exception e) {
            throw new IllegalStateException("failed to serialize channel models", e);
        }
    }

    private static String maskSecret(String value) {
        if (value == null || value.isBlank()) return null;
        String trimmed = value.trim();
        if (trimmed.length() <= 8) return "******";
        int prefix = Math.min(5, trimmed.length() - 4);
        return trimmed.substring(0, prefix) + "******" + trimmed.substring(trimmed.length() - 4);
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
            validateQuota(user.getQuotaToken(), user.getQuotaRequests());
            normalizeLocalLimits(user);
            if (user.getStatus() == null) {
                user.setStatus(1);
            }
            appUserMapper.insert(user);
            // 新增用户可能复用旧 key：立即失效 AuthFilter 缓存
            invalidateAuthCache();
            return user;
        }).subscribeOn(Schedulers.boundedElastic());
    }

    public Mono<AppUser> updateUser(Long id, AppUser user) {
        return Mono.fromCallable(() -> {
            user.setId(id);
            if (user.getApiKey() != null && user.getApiKey().isBlank()) {
                user.setApiKey(null);
            }
            validateQuota(user.getQuotaToken(), user.getQuotaRequests());
            normalizeLocalLimits(user);
            appUserMapper.updateById(user);
            // 更新可能改了 api_key/状态：立即失效 AuthFilter 缓存（Codex P1 修复）
            invalidateAuthCache();
            return user;
        }).subscribeOn(Schedulers.boundedElastic());
    }

    private static void validateQuota(Long quotaToken, Long quotaRequests) {
        if (quotaToken != null && (quotaToken < 0 || quotaToken > MAX_QUOTA_TOKEN)) {
            throw new GatewayException(
                    400, "invalid_request_error", "invalid_quota",
                    "quotaToken must be between 0 and " + MAX_QUOTA_TOKEN);
        }
        if (quotaRequests != null && (quotaRequests < 0 || quotaRequests > MAX_QUOTA_REQUESTS)) {
            throw new GatewayException(
                    400, "invalid_request_error", "invalid_quota",
                    "quotaRequests must be between 0 and " + MAX_QUOTA_REQUESTS);
        }
    }

    /** UA 白名单列宽（与 V24 迁移的 VARCHAR(1024) 一致）. */
    private static final int MAX_UA_ALLOWLIST_LENGTH = 1024;

    /**
     * 令牌级限流 / 客户端控制的入参归一化：
     * 开关统一成 0/1；启用的维度校验参数范围（与设置页输入框上下限一致）。
     * null 字段保持不动 —— updateById 会跳过，语义即「本次不修改该项」。
     */
    private static void normalizeLocalLimits(AppUser user) {
        user.setRateUserEnabled(normalizeFlag(user.getRateUserEnabled()));
        user.setRateIpEnabled(normalizeFlag(user.getRateIpEnabled()));
        user.setConcurrencyEnabled(normalizeFlag(user.getConcurrencyEnabled()));
        user.setUaAllowlistEnabled(normalizeFlag(user.getUaAllowlistEnabled()));

        if (isEnabled(user.getRateUserEnabled())) {
            validateLimit("rateUserMax", user.getRateUserMax(), 1, 10_000);
            validateLimit("rateUserWindow", user.getRateUserWindow(), 1, 3_600);
        }
        if (isEnabled(user.getRateIpEnabled())) {
            validateLimit("rateIpMax", user.getRateIpMax(), 1, 10_000);
            validateLimit("rateIpWindow", user.getRateIpWindow(), 1, 3_600);
        }
        if (isEnabled(user.getConcurrencyEnabled())) {
            validateLimit("concurrencyMax", user.getConcurrencyMax(), 1, 200);
        }
        if (user.getUaAllowlist() != null && user.getUaAllowlist().length() > MAX_UA_ALLOWLIST_LENGTH) {
            throw new GatewayException(400, "invalid_request_error", "invalid_limit",
                    "uaAllowlist must not exceed " + MAX_UA_ALLOWLIST_LENGTH + " characters");
        }
    }

    private static Integer normalizeFlag(Integer flag) {
        return flag == null ? null : (flag == 1 ? 1 : 0);
    }

    private static boolean isEnabled(Integer flag) {
        return flag != null && flag == 1;
    }

    private static void validateLimit(String field, Integer value, int min, int max) {
        if (value == null || value < min || value > max) {
            throw new GatewayException(400, "invalid_request_error", "invalid_limit",
                    field + " must be between " + min + " and " + max + " when enabled");
        }
    }

    public Mono<Void> deleteUser(Long id) {
        return Mono.fromRunnable(() -> appUserMapper.deleteById(id))
                .subscribeOn(Schedulers.boundedElastic())
                .doFinally(signal -> invalidateAuthCache()) // 删除后缓存立即失效（Codex P1 修复）
                .then();
    }

    /** 批量用户操作：delete / setStatus / setQuota / setRequestQuota */
    public Mono<Map<String, Object>> batchUserOperation(String action, List<Long> ids, Integer statusValue, Long quotaValue, Long quotaRequestsValue) {
        return Mono.fromCallable(() -> {
            int count = 0;
            switch (action) {
                case "delete" -> count = appUserMapper.deleteBatchIds(ids);
                case "setStatus" -> {
                    for (Long id : ids) {
                        AppUser u = new AppUser();
                        u.setId(id);
                        u.setStatus(statusValue);
                        appUserMapper.updateById(u);
                        count++;
                    }
                }
                case "setQuota" -> {
                    validateQuota(quotaValue, null);
                    for (Long id : ids) {
                        AppUser u = new AppUser();
                        u.setId(id);
                        u.setQuotaToken(quotaValue);
                        appUserMapper.updateById(u);
                        count++;
                    }
                }
                case "setRequestQuota" -> {
                    validateQuota(null, quotaRequestsValue);
                    for (Long id : ids) {
                        AppUser u = new AppUser();
                        u.setId(id);
                        u.setQuotaRequests(quotaRequestsValue);
                        appUserMapper.updateById(u);
                        count++;
                    }
                }
                default -> throw new GatewayException(400, "invalid_request_error", "unknown_action",
                        "unsupported batch action: " + action);
            }
            invalidateAuthCache();
            return Map.<String, Object>of("success", true, "affected", count);
        }).subscribeOn(Schedulers.boundedElastic());
    }

    private void invalidateAuthCache() {
        if (authFilter != null) {
            authFilter.invalidateUserCache();
        }
        // 令牌级限流 / 客户端控制随令牌一起变，缓存必须同步失效
        if (tokenPolicyService != null) {
            tokenPolicyService.invalidateAll();
        }
        // 并发上限固化在 Semaphore 容量里，改了要丢弃重建
        if (concurrencyGuard != null) {
            concurrencyGuard.reset();
        }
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

    /** 汇总已定价请求的官方费用；range 为 null 时统计全部历史。 */
    public Mono<BigDecimal> totalCost(String range) {
        return Mono.fromCallable(() -> {
            LocalDateTime since = range != null ? parseRangeSince(range) : null;
            BigDecimal sum = usageLogMapper.sumCostSince(since);
            return sum != null ? sum : BigDecimal.ZERO;
        }).subscribeOn(Schedulers.boundedElastic());
    }

    /** 按令牌用户汇总全部已定价请求的官方费用（15s 缓存，避免令牌页反复全表聚合）。 */
    public Mono<Map<Long, BigDecimal>> totalCostByUser() {
        return cachedStats("costByUser", () -> Mono.fromCallable(() -> {
            List<UserCostAggregate> rows = usageLogMapper.sumCostByUser();
            Map<Long, BigDecimal> map = new HashMap<>();
            if (rows != null) {
                for (UserCostAggregate row : rows) {
                    if (row.getUserId() != null) {
                        map.put(row.getUserId(),
                                row.getTotalCost() != null ? row.getTotalCost() : BigDecimal.ZERO);
                    }
                }
            }
            return map;
        }).subscribeOn(Schedulers.boundedElastic()));
    }

    public Mono<List<UsageAggregate>> aggregateByModel(String range) {
        return cachedStats("model:" + range, () -> Mono.fromCallable(() -> {
            List<UsageAggregate> list = usageLogMapper.aggregateByModelSince(parseRangeSince(range));
            return normalizeAggregates(list);
        }).subscribeOn(Schedulers.boundedElastic()));
    }

    public Mono<List<UsageAggregate>> aggregateByChannel(String range) {
        return cachedStats("channel:" + range, () -> Mono.fromCallable(() -> {
            List<UsageAggregate> list = usageLogMapper.aggregateByChannelSince(parseRangeSince(range));
            return normalizeAggregates(list);
        }).subscribeOn(Schedulers.boundedElastic()));
    }

    public Mono<List<UsageAggregate>> aggregateByDay(String range) {
        return cachedStats("day:" + range, () -> Mono.fromCallable(() -> {
            List<UsageAggregate> list = usageLogMapper.aggregateByDaySince(parseRangeSince(range));
            return normalizeAggregates(list);
        }).subscribeOn(Schedulers.boundedElastic()));
    }

    private static List<UsageAggregate> normalizeAggregates(List<UsageAggregate> list) {
        if (list == null) return List.of();
        for (UsageAggregate a : list) {
            if (a.getSuccessRate() == null && a.getRequestCount() != null && a.getRequestCount() > 0
                    && a.getSuccessCount() != null) {
                a.setSuccessRate((double) a.getSuccessCount() / a.getRequestCount());
            }
            if (a.getAvgLatencyMs() != null) {
                a.setAvgLatencyMs(Math.round(a.getAvgLatencyMs().doubleValue()));
            }
        }
        return list;
    }

    /**
     * 高级日志查询 (V6 升级): 时间范围 + status + channel + is_streaming + model/log_source 过滤 + 分页 + 总数.
     * 返回 {logs: [...], total: N, channelNameMap: {...}} 供前端 logs 页. 对应 ccLoad HandleErrors 的分页+过滤.
     */
    public Mono<Map<String, Object>> listLogsAdvanced(int limit, int offset, String range,
                                                      Integer status, Long channelId,
                                                      Integer isStreaming, String model, String logSource) {
        return withAdminBudget(() -> Mono.fromCallable(() -> {
            // 解析时间范围 -> since (UTC)
            LocalDateTime since = parseRangeSince(range);

            LambdaQueryWrapper<UsageLog> w = new LambdaQueryWrapper<UsageLog>()
                    .orderByDesc(UsageLog::getCreatedAt);

            // 计数 + SQL 摘要（禁止全量 selectList 进堆）+ 分页列表
            LambdaQueryWrapper<UsageLog> countW = new LambdaQueryWrapper<>();
            applyLogFilters(countW, since, status, channelId, isStreaming, model, logSource);
            int total = Math.toIntExact(usageLogMapper.selectCount(countW));

            UsageLogSummary summary = usageLogMapper.summarizeFiltered(
                    since, status, channelId, isStreaming, model, logSource, null);
            BigDecimal totalCost = summary != null && summary.getTotalCost() != null
                    ? summary.getTotalCost() : BigDecimal.ZERO;
            long successCount = summary != null && summary.getSuccessCount() != null
                    ? summary.getSuccessCount() : 0L;
            long failedCount = summary != null && summary.getFailedCount() != null
                    ? summary.getFailedCount() : 0L;
            Double avgLatencyMs = summary != null ? summary.getAvgLatencyMs() : null;

            applyLogFilters(w, since, status, channelId, isStreaming, model, logSource);
            w.last("LIMIT " + Math.min(Math.max(limit, 1), 200) + " OFFSET " + Math.max(offset, 0));
            List<UsageLog> logs = usageLogMapper.selectList(w);

            // 时区校正 (UTC -> +8 用于前端展示, 与 W9.6 一致)
            for (UsageLog log : logs) {
                if (log.getCreatedAt() != null) {
                    log.setCreatedAt(log.getCreatedAt()
                            .atOffset(ZoneOffset.UTC)
                            .withOffsetSameInstant(ZoneOffset.ofHours(8))
                            .toLocalDateTime());
                }
            }

            // 批量填充渠道名 (避免 N+1)
            java.util.Set<Long> channelIds = logs.stream()
                    .map(UsageLog::getChannelId)
                    .filter(id -> id != null && id > 0)
                    .collect(Collectors.toSet());
            Map<Long, String> channelNameMap = new HashMap<>();
            if (!channelIds.isEmpty()) {
                List<Channel> channels = channelMapper.selectBatchIds(channelIds);
                for (Channel ch : channels) {
                    channelNameMap.put(ch.getId(), ch.getName());
                }
            }
            Map<String, Object> result = new HashMap<>();
            // Lite 模式：合并还未落库的活跃请求（只在前几页/无过滤时追加，避免翻页时重复）
            List<UsageLog> activeEntries = (offset == 0 && status == null && channelId == null
                    && isStreaming == null && model == null && logSource == null && logService != null)
                    ? logService.activeEntries()
                    : List.of();
            if (!activeEntries.isEmpty()) {
                // 活跃条目插入 DB 日志列表头部（复用已有 channelNameMap）
                List<UsageLog> merged = new ArrayList<>(activeEntries.size() + logs.size());
                for (UsageLog ae : activeEntries) {
                    if (ae.getCreatedAt() != null) {
                        ae.setCreatedAt(ae.getCreatedAt()
                                .atOffset(ZoneOffset.UTC)
                                .withOffsetSameInstant(ZoneOffset.ofHours(8))
                                .toLocalDateTime());
                    }
                }
                merged.addAll(activeEntries);
                merged.addAll(logs);
                result.put("logs", merged);
            } else {
                result.put("logs", logs);
            }
            result.put("total", total + activeEntries.size());
            result.put("totalCost", totalCost);
            result.put("successCount", successCount);
            result.put("failedCount", failedCount);
            result.put("avgLatencyMs", avgLatencyMs == null || avgLatencyMs.isNaN()
                    ? null : (int) Math.round(avgLatencyMs));
            result.put("channelNameMap", channelNameMap);
            return result;
        }).subscribeOn(Schedulers.boundedElastic()));
    }

    /** 应用日志查询过滤条件到 wrapper（count 与 list 共用，保证条件一致）. */
    private void applyLogFilters(LambdaQueryWrapper<UsageLog> w, LocalDateTime since,
                                 Integer status, Long channelId, Integer isStreaming,
                                 String model, String logSource) {
        if (since != null) {
            w.ge(UsageLog::getCreatedAt, since);
        }
        if (status != null) {
            w.eq(UsageLog::getStatus, status);
        }
        if (channelId != null) {
            w.eq(UsageLog::getChannelId, channelId);
        }
        if (isStreaming != null) {
            w.eq(UsageLog::getIsStreaming, isStreaming);
        }
        if (model != null && !model.isBlank()) {
            w.like(UsageLog::getGatewayModel, model);
        }
        if (logSource != null && !logSource.isBlank()) {
            w.eq(UsageLog::getLogSource, logSource);
        }
    }

    /** 解析前端时间范围字符串为 UTC 起始时间. */
    private LocalDateTime parseRangeSince(String range) {
        LocalDate today = LocalDate.now(ZoneOffset.ofHours(8));
        LocalDateTime since;
        if ("yesterday".equalsIgnoreCase(range)) {
            since = today.minusDays(1).atStartOfDay();
        } else if ("this_week".equalsIgnoreCase(range)) {
            since = today.minusDays(7).atStartOfDay();
        } else if ("this_month".equalsIgnoreCase(range)) {
            since = today.withDayOfMonth(1).atStartOfDay();
        } else { // "today" / default
            since = today.atStartOfDay();
        }
        // 转回 UTC 比对数据库 utc 存储
        return since.atOffset(ZoneOffset.ofHours(8))
                .withOffsetSameInstant(ZoneOffset.UTC)
                .toLocalDateTime();
    }

    /** 按 15 分钟聚合（SQL，支持 range 过滤）。 */
    public Mono<List<UsageAggregate>> aggregateByQuarterHour(String range) {
        return cachedStats("qhour:" + range, () -> Mono.fromCallable(() -> {
            List<UsageAggregate> list = usageLogMapper.aggregateByQuarterHourSince(parseRangeSince(range));
            return normalizeAggregates(list);
        }).subscribeOn(Schedulers.boundedElastic()));
    }

    /** 按小时聚合（SQL，支持 range 过滤）。 */
    public Mono<List<UsageAggregate>> aggregateByHour(String range) {
        return cachedStats("hour:" + range, () -> Mono.fromCallable(() -> {
            List<UsageAggregate> list = usageLogMapper.aggregateByHourSince(parseRangeSince(range));
            return normalizeAggregates(list);
        }).subscribeOn(Schedulers.boundedElastic()));
    }

    /**
     * 按 usage_log_id 查询 debug 日志（临时存储，可能已被清理返回 null）.
     * 响应体/请求体用 UTF-8 解码成字符串返回给前端.
     * 不可用时附带诊断字段（开关状态 / 总条数 / 提示），方便前端/用户定位.
     */
    public Mono<Map<String, Object>> getDebugLog(Long usageLogId) {
        return Mono.fromCallable(() -> {
            DebugLog d = debugLogMapper.selectOne(
                    new LambdaQueryWrapper<DebugLog>().eq(DebugLog::getUsageLogId, usageLogId).last("LIMIT 1"));
            if (d == null) {
                boolean enabled = settingService.getBool(
                        com.banlan.prismgate.core.service.DebugLogPolicy.ENABLED_KEY, false);
                long total = debugLogMapper.selectCount(null);
                Map<String, Object> miss = new HashMap<>();
                miss.put("available", false);
                miss.put("reason", "debug_log_not_found");
                miss.put("debugEnabled", enabled);
                miss.put("totalDebugLogs", total);
                if (!enabled) {
                    miss.put("hint", "调试采集当前关闭。请到「系统设置」开启后，再发一条新请求。");
                } else if (total == 0) {
                    miss.put("hint", "采集已开启但库中无任何 debug 记录。请确认：1) 发的是开启后的新请求；2) 记录未超过保留时长；3) 看 gateway 日志是否有 logComplete failed。");
                } else {
                    miss.put("hint", "采集已开启且库中有 " + total + " 条 debug 记录，但本条 logId=" + usageLogId + " 无关联。可能是开启前的旧请求、记录已过期，或该请求命中缓存而未访问上游。");
                }
                return miss;
            }
            Map<String, Object> resp = new HashMap<>();
            resp.put("available", true);
            resp.put("usageLogId", d.getUsageLogId());
            resp.put("reqMethod", d.getReqMethod());
            resp.put("reqUrl", d.getReqUrl());
            resp.put("reqHeaders", d.getReqHeaders());
            resp.put("reqBody", bytesToString(d.getReqBody()));
            resp.put("respStatus", d.getRespStatus());
            resp.put("respHeaders", d.getRespHeaders());
            resp.put("respBody", bytesToString(d.getRespBody()));
            resp.put("createdAt", d.getCreatedAt());
            return resp;
        }).subscribeOn(Schedulers.boundedElastic());
    }

    private static String bytesToString(byte[] bytes) {
        if (bytes == null) return null;
        return new String(bytes, java.nio.charset.StandardCharsets.UTF_8);
    }

    // ===== Export =====

    public Mono<Map<String, Object>> exportData(java.util.Set<String> sections, boolean maskSecrets) {
        return Mono.fromCallable(() -> {
            java.util.Set<String> selected = sections == null || sections.isEmpty()
                    ? java.util.Set.of("channels")
                    : sections;
            Map<String, Object> data = new java.util.LinkedHashMap<>();
            data.put("exportedAt", java.time.OffsetDateTime.now(ZoneOffset.ofHours(8)).toString());
            data.put("sections", selected);
            data.put("secretsMasked", maskSecrets);

            if (selected.contains("channels")) {
                Map<String, Object> channelData = new java.util.LinkedHashMap<>();
                List<Channel> channels = channelMapper.selectList(null);
                for (Channel channel : channels) {
                    if (maskSecrets) channel.setApiKey(maskSecret(channel.getApiKey()));
                }
                channelData.put("items", channels);
                channelData.put("modelMappings", modelMappingMapper.selectList(null));
                data.put("channels", channelData);
            }
            if (selected.contains("logs")) {
                data.put("logs", usageLogMapper.selectList(new LambdaQueryWrapper<UsageLog>()
                        .orderByDesc(UsageLog::getCreatedAt)));
            }
            if (selected.contains("settings")) {
                Map<String, String> settings = settingService.getAll();
                settings.remove("admin_ui_username");
                settings.remove("admin_ui_password_hash");
                data.put("settings", settings);
            }
            if (selected.contains("tokens")) {
                List<AppUser> users = appUserMapper.selectList(null);
                for (AppUser user : users) {
                    if (maskSecrets) user.setApiKey(maskSecret(user.getApiKey()));
                }
                data.put("tokens", users);
            }
            return data;
        }).subscribeOn(Schedulers.boundedElastic());
    }

    public Mono<Map<String, Object>> importData(Map<String, Object> backup) {
        return Mono.fromCallable(() -> {
            Map<String, Object> summary = new java.util.LinkedHashMap<>();
            List<String> errors = new ArrayList<>();
            if (backup == null || backup.isEmpty()) {
                summary.put("success", false);
                summary.put("error", "empty_backup");
                summary.put("errors", List.of("empty_backup"));
                return summary;
            }
            Object channelsNode = backup.get("channels");
            if (channelsNode instanceof Map<?, ?> channelData) {
                int count = 0;
                Object items = channelData.get("items");
                if (items instanceof List<?> values) {
                    for (Object value : values) {
                        try {
                            Channel channel = JSON.convertValue(value, Channel.class);
                            upsertChannel(channel, isMaskedSecret(channel.getApiKey()));
                            count++;
                        } catch (Exception e) {
                            errors.add("channel: " + briefError(e));
                            log.warn("import channel failed: {}", e.toString());
                        }
                    }
                }
                Object mappings = channelData.get("modelMappings");
                if (mappings instanceof List<?> values) {
                    for (Object value : values) {
                        try {
                            ModelMapping mapping = JSON.convertValue(value, ModelMapping.class);
                            upsertModelMapping(mapping);
                        } catch (Exception e) {
                            errors.add("modelMapping: " + briefError(e));
                            log.warn("import modelMapping failed: {}", e.toString());
                        }
                    }
                }
                summary.put("channels", count);
            }
            Object logsNode = backup.get("logs");
            if (logsNode instanceof List<?> values) {
                int count = 0;
                for (Object value : values) {
                    try {
                        UsageLog logRow = JSON.convertValue(value, UsageLog.class);
                        upsertUsageLog(logRow);
                        count++;
                    } catch (Exception e) {
                        errors.add("log: " + briefError(e));
                        log.warn("import usage_log failed: {}", e.toString());
                    }
                }
                summary.put("logs", count);
            }
            Object settingsNode = backup.get("settings");
            if (settingsNode instanceof Map<?, ?> values) {
                int count = 0;
                for (Map.Entry<?, ?> entry : values.entrySet()) {
                    if (entry.getKey() == null || entry.getValue() == null) continue;
                    String key = String.valueOf(entry.getKey());
                    if ("admin_ui_username".equals(key) || "admin_ui_password_hash".equals(key)) continue;
                    try {
                        settingService.set(key, String.valueOf(entry.getValue()));
                        count++;
                    } catch (Exception e) {
                        errors.add("setting " + key + ": " + briefError(e));
                        log.warn("import setting {} failed: {}", key, e.toString());
                    }
                }
                summary.put("settings", count);
            }
            Object tokensNode = backup.get("tokens");
            if (tokensNode instanceof List<?> values) {
                int count = 0;
                int regeneratedKeys = 0;
                for (Object value : values) {
                    try {
                        AppUser user = JSON.convertValue(value, AppUser.class);
                        if (upsertUser(user, isMaskedSecret(user.getApiKey()))) {
                            regeneratedKeys++;
                        }
                        count++;
                    } catch (Exception e) {
                        errors.add("token: " + briefError(e));
                        log.warn("import token failed: {}", e.toString());
                    }
                }
                invalidateAuthCache();
                summary.put("tokens", count);
                if (regeneratedKeys > 0) {
                    summary.put("tokensKeyRegenerated", regeneratedKeys);
                }
            }
            // 有成功写入即 success；错误只进 errors，避免整单 500 掩盖已恢复数据
            boolean any = summary.containsKey("channels") || summary.containsKey("logs")
                    || summary.containsKey("settings") || summary.containsKey("tokens");
            summary.put("success", any || errors.isEmpty());
            if (!errors.isEmpty()) {
                summary.put("errors", errors);
                if (!any) {
                    summary.put("error", errors.get(0));
                }
            }
            return summary;
        }).subscribeOn(Schedulers.boundedElastic());
    }

    private void upsertChannel(Channel channel, boolean maskedSecret) {
        Channel existing = channel.getId() == null ? null : channelMapper.selectById(channel.getId());
        if (existing != null) {
            if (maskedSecret || isBlank(channel.getApiKey())) {
                channel.setApiKey(existing.getApiKey());
            }
            channelMapper.updateById(channel);
            return;
        }
        // 新建：api_key NOT NULL；脱敏/空密钥用占位，避免 insert 500
        if (maskedSecret || isBlank(channel.getApiKey())) {
            channel.setApiKey("");
        }
        channelMapper.insert(channel);
    }

    private void upsertModelMapping(ModelMapping mapping) {
        if (mapping.getId() != null && modelMappingMapper.selectById(mapping.getId()) != null) {
            modelMappingMapper.updateById(mapping);
        } else {
            modelMappingMapper.insert(mapping);
        }
    }

    private void upsertUsageLog(UsageLog log) {
        if (log.getId() != null && usageLogMapper.selectById(log.getId()) != null) {
            usageLogMapper.updateById(log);
        } else {
            usageLogMapper.insert(log);
        }
    }

    /**
     * @return true 表示新建时因脱敏/空密钥重新生成了 api_key
     */
    private boolean upsertUser(AppUser user, boolean maskedSecret) {
        AppUser existing = user.getId() == null ? null : appUserMapper.selectById(user.getId());
        if (existing != null) {
            if (maskedSecret || isBlank(user.getApiKey())) {
                user.setApiKey(existing.getApiKey());
            }
            appUserMapper.updateById(user);
            return false;
        }
        // 新建：api_key NOT NULL UNIQUE；脱敏备份无法还原明文，按 createUser 规则生成新 key
        boolean regenerated = false;
        if (maskedSecret || isBlank(user.getApiKey())) {
            user.setApiKey("sk-" + UUID.randomUUID().toString().replace("-", ""));
            regenerated = true;
        }
        if (user.getQuotaToken() == null) {
            user.setQuotaToken(1_000_000L);
        }
        if (user.getStatus() == null) {
            user.setStatus(1);
        }
        if (user.getUsedToken() == null) {
            user.setUsedToken(0L);
        }
        appUserMapper.insert(user);
        return regenerated;
    }

    private static boolean isMaskedSecret(String value) {
        return value != null && value.contains("******");
    }

    private static boolean isBlank(String value) {
        return value == null || value.isBlank();
    }

    private static String briefError(Throwable e) {
        Throwable c = e;
        while (c.getCause() != null && c.getCause() != c) {
            c = c.getCause();
        }
        String msg = c.getMessage();
        if (msg == null || msg.isBlank()) {
            msg = c.getClass().getSimpleName();
        }
        // 截断过长的 MyBatis 包装信息
        if (msg.length() > 180) {
            msg = msg.substring(0, 180) + "...";
        }
        return msg;
    }
    // ===== Settings =====

    /** 读全部设置 (前端设置页). */
    public Mono<Map<String, String>> getSettings() {
        return Mono.fromCallable(() -> {
                    Map<String, String> settings = settingService.getAll();
                    settings.remove("admin_ui_username");
                    settings.remove("admin_ui_password_hash");
                    return settings;
                }).subscribeOn(Schedulers.boundedElastic());
    }

    /**
     * 批量更新设置. 只接受白名单 key（防止任意写入）.
     * 返回更新后的全部设置.
     */
    public Mono<Map<String, String>> updateSettings(Map<String, String> updates) {
        return Mono.fromCallable(() -> {
            // 白名单：只允许改这些 key
            java.util.Set<String> allowed = java.util.Set.of(
                    "debug_log_enabled",
                    "debug_log_retention_minutes",
                    "debug_log_body_limit_kb",
                    "debug_failure_sample_percent",
                    "debug_failure_body_limit_kb",
                    "request_log_clear_interval_days",
                    "proxy_mode",
                    "proxy_url",
                    "backup_export_channels",
                    "backup_export_logs",
                    "backup_export_settings",
                    "backup_export_tokens",
                    "backup_mask_secrets",
                    "ua_allowlist_enabled",
                    "ua_allowlist",
                    "rate_limit_user_enabled",
                    "rate_limit_user_max",
                    "rate_limit_user_window",
                    "rate_limit_ip_enabled",
                    "rate_limit_ip_max",
                    "rate_limit_ip_window",
                    "concurrency_enabled",
                    "concurrency_max",
                    "circuit_breaker_enabled"
            );
            boolean proxyChanged = false;
            boolean concurrencyChanged = false;
            boolean rateLimitChanged = false;
            for (Map.Entry<String, String> e : updates.entrySet()) {
                if (allowed.contains(e.getKey()) && e.getValue() != null) {
                    String value = e.getValue();
                    if ("request_log_clear_interval_days".equals(e.getKey())) {
                        int days;
                        try {
                            days = Integer.parseInt(value);
                        } catch (NumberFormatException ex) {
                            days = 30;
                        }
                        value = String.valueOf(Math.min(30, Math.max(1, days)));
                    }
                    if ("debug_log_body_limit_kb".equals(e.getKey())) {
                        value = String.valueOf(clampSettingInt(value, 512, 1, 512));
                    }
                    if ("debug_failure_sample_percent".equals(e.getKey())) {
                        value = String.valueOf(clampSettingInt(value, 0, 0, 100));
                    }
                    if ("debug_failure_body_limit_kb".equals(e.getKey())) {
                        value = String.valueOf(clampSettingInt(value, 64, 1, 512));
                    }
                    settingService.set(e.getKey(), value);
                    if ("proxy_mode".equals(e.getKey()) || "proxy_url".equals(e.getKey())) {
                        proxyChanged = true;
                    }
                    String key = e.getKey();
                    if (key.startsWith("concurrency_")) {
                        concurrencyChanged = true;
                    }
                    if (key.startsWith("rate_limit_")) {
                        rateLimitChanged = true;
                    }
                }
            }
            if (proxyChanged && webClientProvider != null) {
                webClientProvider.refresh();
            }
            if (concurrencyChanged && concurrencyGuard != null) {
                concurrencyGuard.refresh();
            }
            if (rateLimitChanged && rateLimiter != null) {
                rateLimiter.refresh();
            }
            return settingService.getAll();
        }).subscribeOn(Schedulers.boundedElastic());
    }

    private static int clampSettingInt(String value, int fallback, int min, int max) {
        int parsed;
        try {
            parsed = Integer.parseInt(value);
        } catch (NumberFormatException ex) {
            parsed = fallback;
        }
        return Math.min(max, Math.max(min, parsed));
    }
}
