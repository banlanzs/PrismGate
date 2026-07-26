package com.banlan.prismgate.admin.controller;

import com.banlan.prismgate.admin.dto.UsageAggregate;
import com.banlan.prismgate.infra.entity.Channel;
import com.banlan.prismgate.infra.entity.ModelMapping;
import com.banlan.prismgate.admin.service.AdminService;
import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import com.banlan.prismgate.gateway.filter.AdminBasicAuthFilter;
import com.banlan.prismgate.gateway.resilience.SettingService;
import org.springframework.stereotype.Controller;
import org.springframework.ui.Model;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.ModelAttribute;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.ResponseBody;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.HexFormat;
import java.util.List;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.security.spec.KeySpec;
import java.util.Base64;
import javax.crypto.SecretKeyFactory;
import javax.crypto.spec.PBEKeySpec;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

/**
 * 管理后台看板 (Thymeleaf 服务端渲染). /admin/ui 不鉴权 (内网用, 简历项目).
 * 页面: channels / users / usage.
 * 表单提交: /admin/ui/channels (POST 新增) 等, 复用看板路径 (已在 AuthFilter 白名单).
 */
@Slf4j
@Controller
@RequestMapping
public class AdminUiController {

    private static final String ADMIN_USERNAME = "admin_ui_username";
    private static final String ADMIN_PASSWORD_HASH = "admin_ui_password_hash";
    private final AdminService adminService;
    private final com.banlan.prismgate.admin.service.ChannelTestService channelTestService;
    private final SettingService settingService;
    private final com.banlan.prismgate.admin.service.ModelPriceService modelPriceService;

    /** 日志查询 single-flight + ETag（可选注入，测试中为 null）。 */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private LogQueryCache logQueryCache;

    @org.springframework.beans.factory.annotation.Autowired
    public AdminUiController(AdminService adminService, com.banlan.prismgate.admin.service.ChannelTestService channelTestService,
                             SettingService settingService, com.banlan.prismgate.admin.service.ModelPriceService modelPriceService) {
        this.adminService = adminService;
        this.channelTestService = channelTestService;
        this.settingService = settingService;
        this.modelPriceService = modelPriceService;
    }
    /** 兼容不涉及认证流程的既有控制器单元测试。 */
    public AdminUiController(AdminService adminService, com.banlan.prismgate.admin.service.ChannelTestService channelTestService) {
        this(adminService, channelTestService, null, null);
    }

    @GetMapping("/setup")
    public String setup() {
        return isAdminInitialized() ? "redirect:/login" : "admin/setup";
    }

    @PostMapping("/setup")
    public Mono<String> setupSubmit(ServerWebExchange exchange) {
        return exchange.getFormData().flatMap(form -> {
            String username = form.getFirst("username");
            String password = form.getFirst("password");
            String confirmPassword = form.getFirst("confirmPassword");
            if (isAdminInitialized()) return Mono.just("redirect:/login");
            if (username == null || username.trim().length() < 3 || username.trim().length() > 64
                    || password == null || password.length() < 8 || !password.equals(confirmPassword)) {
                return Mono.just("redirect:/setup?error=1");
            }
            return Mono.fromCallable(() -> {
                synchronized (this) {
                    if (!isAdminInitialized()) {
                        settingService.set(ADMIN_USERNAME, username.trim());
                        settingService.set(ADMIN_PASSWORD_HASH, hashPassword(password));
                    }
                    return "redirect:/login";
                }
            }).subscribeOn(reactor.core.scheduler.Schedulers.boundedElastic());
        });
    }
    @GetMapping("/login")
    public String login() { return isAdminInitialized() ? "admin/login" : "redirect:/setup"; }

    @PostMapping("/login")
    public Mono<String> loginSubmit(ServerWebExchange exchange) {
        return exchange.getFormData().flatMap(form -> {
            String username = form.getFirst("username");
            String password = form.getFirst("password");
            if (!isAdminInitialized() || username == null || password == null
                    || !username.equals(settingService.get(ADMIN_USERNAME, ""))
                    || !verifyPassword(password, settingService.get(ADMIN_PASSWORD_HASH, ""))) {
                return Mono.just("redirect:/login?error=1");
            }
            // 如果旧格式（无迭代次数的 salt:hash），自动升级为新格式
            String stored = settingService.get(ADMIN_PASSWORD_HASH, "");
            if (stored.split(":").length == 2) {
                settingService.set(ADMIN_PASSWORD_HASH, hashPassword(password));
            }
            return exchange.getSession().map(session -> {
                session.getAttributes().put(AdminBasicAuthFilter.SESSION_KEY, true);
                return "redirect:/dashboard";
            });
        });
    }

    @PostMapping("/logout")
    public Mono<String> logout(ServerWebExchange exchange) {
        return exchange.getSession()
                .flatMap(session -> session.invalidate())
                .thenReturn("redirect:/login");
    }

    private boolean isAdminInitialized() { return !settingService.get(ADMIN_PASSWORD_HASH, "").isBlank(); }

    private static final int PBKDF2_ITERATIONS = 50_000;
    private static final int PBKDF2_LEGACY_ITERATIONS = 210_000;

    private static String hashPassword(String password) {
        try {
            byte[] salt = new byte[16]; new SecureRandom().nextBytes(salt);
            byte[] hash = pbkdf2(password.toCharArray(), salt, PBKDF2_ITERATIONS);
            return PBKDF2_ITERATIONS + ":" + Base64.getEncoder().encodeToString(salt)
                    + ":" + Base64.getEncoder().encodeToString(hash);
        } catch (Exception e) { throw new IllegalStateException("unable to hash administrator password", e); }
    }

    private static boolean verifyPassword(String password, String stored) {
        try {
            String[] parts = stored.split(":", 3);
            if (parts.length == 3) {
                // 新格式: iterations:salt:hash
                int iters = Integer.parseInt(parts[0]);
                byte[] salt = Base64.getDecoder().decode(parts[1]);
                byte[] expected = Base64.getDecoder().decode(parts[2]);
                return MessageDigest.isEqual(pbkdf2(password.toCharArray(), salt, iters), expected);
            } else if (parts.length == 2) {
                // 旧格式兼容: salt:hash (210,000 次迭代)
                byte[] salt = Base64.getDecoder().decode(parts[0]);
                byte[] expected = Base64.getDecoder().decode(parts[1]);
                return MessageDigest.isEqual(
                        pbkdf2(password.toCharArray(), salt, PBKDF2_LEGACY_ITERATIONS), expected);
            }
            return false;
        } catch (Exception e) { return false; }
    }

    private static byte[] pbkdf2(char[] password, byte[] salt, int iterations) throws Exception {
        KeySpec spec = new PBEKeySpec(password, salt, iterations, 256);
        return SecretKeyFactory.getInstance("PBKDF2WithHmacSHA256").generateSecret(spec).getEncoded();
    }
    @GetMapping("/landing")
    public Mono<String> landing(Model model) {
        return Mono.zip(
                adminService.listChannels(),
                adminService.listUsers()
        ).doOnNext(tuple -> {
            model.addAttribute("channels", tuple.getT1());
            model.addAttribute("users", tuple.getT2());
            model.addAttribute("active", "index");
        }).thenReturn("admin/index");
    }

    @GetMapping
    public String index() {
        return "redirect:/dashboard";
    }

    @GetMapping("/dashboard")
    public Mono<String> dashboard(Model model, @RequestParam(defaultValue = "today") String range) {
        return Mono.zip(
                adminService.aggregateByModel(range),
                adminService.aggregateByChannel(range),
                adminService.aggregateByDay(range),
                adminService.aggregateByHour(range),
                adminService.aggregateByQuarterHour(range),
                adminService.listChannels(),
                adminService.totalCost(range)
        ).doOnNext(tuple -> {
            List<UsageAggregate> byModel = tuple.getT1();
            List<UsageAggregate> byChannel = tuple.getT2();
            List<UsageAggregate> byDay = tuple.getT3();
            List<UsageAggregate> byHour = tuple.getT4();
            List<UsageAggregate> byQuarter = tuple.getT5();
            List<Channel> channels = tuple.getT6();
            java.math.BigDecimal totalCost = tuple.getT7();

            Map<Long, String> channelNameMap = channels.stream()
                    .collect(Collectors.toMap(Channel::getId, Channel::getName));
            // String-keyed map for Thymeleaf (groupKey is CAST(channel_id AS CHAR))
            Map<String, String> channelNameByGroupKey = channels.stream()
                    .collect(Collectors.toMap(ch -> String.valueOf(ch.getId()), Channel::getName));

            long totalRequests = byModel.stream().mapToLong(UsageAggregate::getRequestCount).sum();
            long totalTokens = byModel.stream().mapToLong(a -> a.getTotalTokens() == null ? 0 : a.getTotalTokens()).sum();
            long totalSuccess = byModel.stream().mapToLong(a -> a.getSuccessCount() == null ? 0 : a.getSuccessCount()).sum();
            double overallRate = totalRequests == 0 ? 0.0 : (double) totalSuccess / totalRequests;

            model.addAttribute("byModel", byModel);
            model.addAttribute("byChannel", byChannel);
            model.addAttribute("byDay", byDay);
            model.addAttribute("byHour", byHour);
            model.addAttribute("byQuarter", byQuarter);
            model.addAttribute("channelNameMap", channelNameMap);
            model.addAttribute("channelNameByGroupKey", channelNameByGroupKey);
            model.addAttribute("channels", channels);
            model.addAttribute("totalRequests", totalRequests);
            model.addAttribute("totalTokens", totalTokens);
            model.addAttribute("totalCost", totalCost);
            model.addAttribute("range", range);
            model.addAttribute("successRate", overallRate);
            model.addAttribute("active", "dashboard");
        }).thenReturn("admin/dashboard");
    }

    @GetMapping("/channels")
    public Mono<String> channels(Model model) {
        return Mono.zip(adminService.listChannels(), adminService.mappingsByChannel())
                .doOnNext(tuple -> {
                    List<Channel> channels = tuple.getT1();
                    Map<Long, List<ModelMapping>> channelMappingsMap = tuple.getT2();
                    // 每渠道对外模型名列表（列表 badge + 顶部筛选，对外名去重）
                    Map<Long, List<String>> channelGatewayModelsMap = new java.util.HashMap<>();
                    channelMappingsMap.forEach((cid, list) -> channelGatewayModelsMap.put(cid,
                            list.stream().map(ModelMapping::getGatewayModel)
                                    .filter(v -> v != null && !v.isBlank())
                                    .distinct().toList()));
                    model.addAttribute("channels", channels);
                    model.addAttribute("channelMappingsMap", channelMappingsMap);
                    model.addAttribute("channelGatewayModelsMap", channelGatewayModelsMap);
                    model.addAttribute("active", "channels");
                }).thenReturn("admin/channels");
    }

    @GetMapping("/playground")
    public Mono<String> playground(Model model) {
        return Mono.zip(adminService.listChannels(), adminService.mappingsByChannel())
                .doOnNext(tuple -> {
                    Map<Long, List<ModelMapping>> mappings = tuple.getT2();
                    // 测试场：对话渠道 + 生图渠道均可选；模型网关自动调度仅含对话渠道模型
                    List<Channel> availableChannels = tuple.getT1().stream()
                            .filter(channel -> channel.getStatus() != null
                                && (channel.getStatus() == 1 || channel.getStatus() == 2))
                            .toList();
                    java.util.Set<Long> chatChannelIds = availableChannels.stream()
                            .filter(ch -> !ch.isImageChannel())
                            .map(Channel::getId).collect(java.util.stream.Collectors.toSet());
                    List<Map<String, Object>> channels = availableChannels.stream()
                            .map(channel -> {
                                Map<String, Object> option = new java.util.LinkedHashMap<>();
                                option.put("id", channel.getId());
                                option.put("name", channel.getName());
                                option.put("kind", channel.isImageChannel() ? "image" : "chat");
                                List<String> models = mappings.getOrDefault(channel.getId(), List.of()).stream()
                                        .filter(mapping -> mapping.getEnabled() != null && mapping.getEnabled() == 1)
                                        .map(ModelMapping::getGatewayModel)
                                        .filter(value -> value != null && !value.isBlank())
                                        .distinct().sorted().toList();
                                // 生图可能只写了 channel.models 未建 mapping
                                if (models.isEmpty() && channel.getModels() != null && !channel.getModels().isBlank()) {
                                    try {
                                        com.fasterxml.jackson.databind.JsonNode arr =
                                                new com.fasterxml.jackson.databind.ObjectMapper()
                                                        .readTree(channel.getModels());
                                        if (arr.isArray()) {
                                            java.util.List<String> fromJson = new java.util.ArrayList<>();
                                            arr.forEach(n -> {
                                                if (n != null && n.isTextual() && !n.asText().isBlank()) {
                                                    fromJson.add(n.asText().trim());
                                                }
                                            });
                                            models = fromJson.stream().distinct().sorted().toList();
                                        }
                                    } catch (Exception ignored) {
                                    }
                                }
                                option.put("models", models);
                                return option;
                            })
                            .filter(channel -> !((List<?>) channel.get("models")).isEmpty())
                            .toList();
                    List<String> gatewayModels = mappings.entrySet().stream()
                            .filter(entry -> chatChannelIds.contains(entry.getKey()))
                            .flatMap(entry -> entry.getValue().stream())
                            .filter(mapping -> mapping.getEnabled() != null && mapping.getEnabled() == 1)
                            .map(ModelMapping::getGatewayModel)
                            .filter(value -> value != null && !value.isBlank())
                            .distinct().sorted().toList();
                    model.addAttribute("playgroundChannels", channels);
                    model.addAttribute("playgroundGatewayModels", gatewayModels);
                    model.addAttribute("active", "playground");
                }).thenReturn("admin/playground");
    }

    @GetMapping({"/tokens", "/users"})
    public Mono<String> users(Model model) {
        return Mono.zip(adminService.listUsers(), adminService.listChannels(),
                        adminService.listActiveGatewayModels(), adminService.totalCostByUser())
                .doOnNext(tuple -> {
                    model.addAttribute("users", tuple.getT1());
                    model.addAttribute("channels", tuple.getT2());
                    model.addAttribute("userCostMap", tuple.getT4());
                    // 仅当前仍存在渠道上的对外模型，不含已删渠道的孤儿映射
                    model.addAttribute("gatewayModels", tuple.getT3());
                    model.addAttribute("active", "users");
                }).thenReturn("admin/users");
    }
    @GetMapping("/usage")
    public Mono<String> usage(Model model, @RequestParam(defaultValue = "today") String range) {
        return Mono.zip(
                adminService.aggregateByModel(range),
                adminService.aggregateByChannel(range),
                adminService.aggregateByDay(range),
                adminService.aggregateByHour(range),
                adminService.aggregateByQuarterHour(range),
                adminService.listChannels(),
                adminService.totalCost(range)
        ).doOnNext(tuple -> {
            List<UsageAggregate> byModel = tuple.getT1();
            List<UsageAggregate> byChannel = tuple.getT2();
            List<UsageAggregate> byDay = tuple.getT3();
            List<UsageAggregate> byHour = tuple.getT4();
            List<UsageAggregate> byQuarter = tuple.getT5();
            List<Channel> channels = tuple.getT6();
            java.math.BigDecimal totalCost = tuple.getT7();

            Map<Long, String> channelNameMap = channels.stream()
                    .collect(Collectors.toMap(Channel::getId, Channel::getName));
            Map<String, String> channelNameByGroupKey = channels.stream()
                    .collect(Collectors.toMap(ch -> String.valueOf(ch.getId()), Channel::getName));

            long totalRequests = byModel.stream().mapToLong(UsageAggregate::getRequestCount).sum();
            long totalTokens = byModel.stream().mapToLong(a -> a.getTotalTokens() == null ? 0 : a.getTotalTokens()).sum();
            long totalSuccess = byModel.stream().mapToLong(a -> a.getSuccessCount() == null ? 0 : a.getSuccessCount()).sum();
            double overallRate = totalRequests == 0 ? 0.0 : (double) totalSuccess / totalRequests;

            model.addAttribute("byModel", byModel);
            model.addAttribute("byChannel", byChannel);
            model.addAttribute("byDay", byDay);
            model.addAttribute("byHour", byHour);
            model.addAttribute("byQuarter", byQuarter);
            model.addAttribute("channelNameMap", channelNameMap);
            model.addAttribute("channelNameByGroupKey", channelNameByGroupKey);
            model.addAttribute("totalRequests", totalRequests);
            model.addAttribute("totalTokens", totalTokens);
            model.addAttribute("totalCost", totalCost);
            model.addAttribute("successRate", String.format("%.1f%%", overallRate * 100));
            model.addAttribute("range", range);
            model.addAttribute("active", "usage");
        }).thenReturn("admin/usage");
    }

    @GetMapping("/logs")
    public String logs() {
        return "admin/logs";
    }

    @GetMapping("/prices")
    public String prices(Model model) {
        model.addAttribute("active", "prices");
        return "admin/prices";
    }

    // ===== 表单提交 (不鉴权, /admin/ui 在白名单) =====

    @PostMapping("/channels")
    public Mono<String> saveChannel(@ModelAttribute Channel channel,
                                     ServerWebExchange exchange) {
        // models 直接由 @ModelAttribute 从表单 name="models" 绑入 Channel.models；
        // modelMappingsJson 非 Channel 字段，须从 form body 读取（WebFlux 下 @RequestParam 不读 form body）。
        return exchange.getFormData().flatMap(formData -> {
            String modelMappingsJson = formData.getFirst("modelMappingsJson");
            String sourceChannelIdValue = formData.getFirst("sourceChannelId");
            Mono<Channel> saveOperation = sourceChannelIdValue == null || sourceChannelIdValue.isBlank()
                    ? adminService.createChannel(channel)
                    : adminService.copyChannel(Long.valueOf(sourceChannelIdValue), channel);
            return saveOperation
                    .flatMap(savedChannel -> {
                        if (modelMappingsJson != null && !modelMappingsJson.isBlank()) {
                            return parseAndSaveMappings(savedChannel.getId(), modelMappingsJson);
                        }
                        return Mono.empty();
                    })
                    .thenReturn("redirect:/channels");
        });
    }

    @PostMapping("/channels/{id}")
    public Mono<String> updateChannel(@PathVariable Long id, @ModelAttribute Channel channel,
                                      ServerWebExchange exchange) {
        return exchange.getFormData().flatMap(formData -> {
            String modelMappingsJson = formData.getFirst("modelMappingsJson");
            return adminService.updateChannel(id, channel)
                    .flatMap(updated -> {
                        if (modelMappingsJson != null && !modelMappingsJson.isBlank()) {
                            return parseAndReplaceMappings(id, modelMappingsJson);
                        }
                        return Mono.empty();
                    })
                    .thenReturn("redirect:/channels");
        });
    }

    @GetMapping("/channels/{id}/delete")
    public Mono<String> deleteChannel(@PathVariable Long id) {
        return adminService.deleteChannel(id).thenReturn("redirect:/channels");
    }

    @PostMapping("/channels/{id}/status")
    public Mono<String> updateChannelStatus(@PathVariable Long id,
                                            ServerWebExchange exchange) {
        return exchange.getFormData().flatMap(formData -> {
            String value = formData.getFirst("status");
            Integer status = "1".equals(value) ? 1 : "0".equals(value) ? 0 : null;
            return adminService.updateChannelStatus(id, status)
                    .thenReturn("redirect:/channels");
        });
    }

    @PostMapping("/users")
    public Mono<String> saveUser(@ModelAttribute com.banlan.prismgate.infra.entity.AppUser user) {
        return adminService.createUser(user).thenReturn("redirect:/tokens");
    }

    @PostMapping("/users/{id}")
    public Mono<String> updateUser(@PathVariable Long id,
                                   @ModelAttribute com.banlan.prismgate.infra.entity.AppUser user) {
        return adminService.updateUser(id, user).thenReturn("redirect:/tokens");
    }

    @GetMapping("/users/{id}/delete")
    public Mono<String> deleteUser(@PathVariable Long id) {
        return adminService.deleteUser(id).thenReturn("redirect:/tokens");
    }

    /** 快速切换用户启用/禁用（表单提交，与渠道状态切换一致） */
    @PostMapping("/users/{id}/status")
    public Mono<String> updateUserStatus(@PathVariable Long id,
                                         ServerWebExchange exchange) {
        return exchange.getFormData().flatMap(formData -> {
            String value = formData.getFirst("status");
            Integer status = "1".equals(value) ? 1 : "0".equals(value) ? 0 : null;
            return adminService.batchUserOperation("setStatus", List.of(id), status, null, null)
                    .thenReturn("redirect:/tokens");
        });
    }

    /** 批量用户操作 (JSON API) */
    @PostMapping(value = "/api/users/batch", produces = MediaType.APPLICATION_JSON_VALUE)
    @ResponseBody
    public Mono<Map<String, Object>> batchUserOperation(@RequestBody Map<String, Object> body) {
        String action = (String) body.get("action");
        @SuppressWarnings("unchecked")
        List<Integer> rawIds = (List<Integer>) body.get("ids");
        List<Long> ids = rawIds.stream().map(Long::valueOf).toList();
        Integer statusValue = body.get("statusValue") != null ? ((Number) body.get("statusValue")).intValue() : null;
        Long quotaValue = body.get("quotaValue") != null ? ((Number) body.get("quotaValue")).longValue() : null;
        Long quotaRequestsValue = body.get("quotaRequestsValue") != null ? ((Number) body.get("quotaRequestsValue")).longValue() : null;
        return adminService.batchUserOperation(action, ids, statusValue, quotaValue, quotaRequestsValue);
    }

    /**
     * 解析前端提交的 modelMappingsJson, 批量创建映射.
     */
    private Mono<Void> parseAndSaveMappings(Long channelId, String json) {
        List<ModelMapping> mappings = parseMappings(json);
        return mappings == null ? Mono.empty() : adminService.batchCreateModelMappings(channelId, mappings);
    }

    private Mono<Void> parseAndReplaceMappings(Long channelId, String json) {
        List<ModelMapping> mappings = parseMappings(json);
        return mappings == null ? Mono.empty() : adminService.replaceModelMappings(channelId, mappings);
    }

    private List<ModelMapping> parseMappings(String json) {
        try {
            com.fasterxml.jackson.databind.JsonNode arr = new com.fasterxml.jackson.databind.ObjectMapper().readTree(json);
            if (arr.isArray()) {
                java.util.List<ModelMapping> mappings = new java.util.ArrayList<>();
                for (com.fasterxml.jackson.databind.JsonNode node : arr) {
                    ModelMapping m = new ModelMapping();
                    m.setGatewayModel(node.get("gatewayModel").asText());
                    m.setUpstreamModel(node.get("upstreamModel").asText());
                    m.setEnabled(node.has("enabled") ? node.get("enabled").asInt(1) : 1);
                    mappings.add(m);
                }
                return mappings;
            }
        } catch (Exception e) {
            // P2-5: 解析失败不影响渠道保存, 但抬到 warn 以便前端报错时有据可查
            log.warn("parseMappings failed (json={}): {}", json, e.toString());
        }
        return null;
    }

    // ===== JSON API (供前端 AJAX 调用) =====

    /**
     * 从上游拉取模型列表. GET /admin/ui/api/fetch-models?baseUrl=...&apiKey=...&protocol=OPENAI_CHAT
     * 前端直接传表单值 (渠道还没保存, 无 channelId).
     */
    @GetMapping(value = "/api/fetch-models", produces = MediaType.APPLICATION_JSON_VALUE)
    @ResponseBody
    public Mono<Map<String, Object>> fetchModels(@RequestParam String baseUrl,
                                                 @RequestParam(required = false) String apiKey,
                                                 @RequestParam String protocol,
                                                 @RequestParam(required = false) Long channelId,
                                                 @RequestParam(required = false) String modelsPath) {
        return adminService.fetchUpstreamModels(channelId, baseUrl, apiKey, protocol, modelsPath)
                .map(models -> Map.<String, Object>of("success", true, "models", models))
                .onErrorResume(error -> Mono.just(Map.of(
                        "success", false,
                        "error", "上游模型列表请求失败: " + error.getMessage())));
    }

    /**
     * 批量创建模型映射 (渠道保存后). POST /admin/ui/api/batch-mappings
     */
    @PostMapping(value = "/api/batch-mappings", produces = MediaType.APPLICATION_JSON_VALUE)
    @ResponseBody
    public Mono<Map<String, Object>> batchCreateMappings(@RequestParam Long channelId,
                                                          @RequestBody List<ModelMapping> mappings) {
        return adminService.batchCreateModelMappings(channelId, mappings)
                .thenReturn(Map.of("success", true, "count", mappings.size()));
    }

    /**
     * 渠道列表 (JSON). GET /admin/ui/api/channels-list
     * 供前端新增渠道后获取最新列表, 找到新创建的 channelId.
     */
    @GetMapping(value = "/api/channels-list", produces = MediaType.APPLICATION_JSON_VALUE)
    @ResponseBody
    public Mono<List<Channel>> channelsList() {
        return adminService.listChannels();
    }

    /**
     * 渠道启用/禁用 (JSON). POST /api/channels/{id}/status body: {"status":1}
     * 与表单版 /channels/{id}/status 等价，但返回 JSON 供列表页局部刷新该行，免整页重渲染。
     */
    @PostMapping(value = "/api/channels/{id}/status", produces = MediaType.APPLICATION_JSON_VALUE)
    @ResponseBody
    public Mono<Map<String, Object>> apiUpdateChannelStatus(@PathVariable("id") Long id,
                                                            @RequestBody Map<String, Object> body) {
        Object raw = body == null ? null : body.get("status");
        Integer status = raw instanceof Number n ? n.intValue() : null;
        return adminService.updateChannelStatus(id, status)
                .map(ch -> Map.<String, Object>of("ok", true, "status", ch.getStatus()));
    }

    /**
     * 删除渠道 (JSON). DELETE /api/channels/{id}
     * 与表单版 /channels/{id}/delete 等价，返回 JSON 供列表页直接移除该行。
     */
    @org.springframework.web.bind.annotation.DeleteMapping(
            value = "/api/channels/{id}", produces = MediaType.APPLICATION_JSON_VALUE)
    @ResponseBody
    public Mono<Map<String, Object>> apiDeleteChannel(@PathVariable("id") Long id) {
        return adminService.deleteChannel(id)
                .thenReturn(Map.<String, Object>of("ok", true));
    }

    /**
     * 获取渠道的未脱敏 API Key（供前端复制按钮使用）.
     * GET /admin/ui/api/channels/{id}/key
     */
    @GetMapping(value = "/api/channels/{id}/key", produces = MediaType.APPLICATION_JSON_VALUE)
    @ResponseBody
    public Mono<ResponseEntity<Map<String, String>>> getChannelApiKey(@PathVariable("id") Long id) {
        return adminService.getChannelApiKey(id)
                .map(key -> key == null
                        ? ResponseEntity.notFound().<Map<String, String>>build()
                        : ResponseEntity.ok(Map.of("apiKey", key)));
    }

    // ===== W14: 多 Key CRUD JSON API =====

    /** 列出某 channel 的全部 key (含禁用/熔断). GET /admin/ui/api/channels/{id}/keys */
    @GetMapping(value = "/api/channels/{id}/keys", produces = MediaType.APPLICATION_JSON_VALUE)
    @ResponseBody
    public java.util.List<java.util.Map<String, Object>> listKeys(@PathVariable("id") Long id) {
        java.util.List<com.banlan.prismgate.infra.entity.ChannelKey> keys = adminService.listChannelKeys(id);
        java.util.List<java.util.Map<String, Object>> out = new java.util.ArrayList<>();
        for (com.banlan.prismgate.infra.entity.ChannelKey k : keys) {
            java.util.Map<String, Object> m = new java.util.LinkedHashMap<>();
            m.put("id", k.getId());
            m.put("keyIndex", k.getKeyIndex());
            m.put("status", k.getStatus());
            m.put("failCount", k.getFailCount());
            m.put("openCount", k.getOpenCount());
            m.put("lastCheckTime", k.getLastCheckTime() == null ? null : k.getLastCheckTime().toString());
            // 脱敏展示: 仅 prefix/suffix, 复制按钮走 /keys/{keyId} 完整拉取
            String v = k.getKeyValue();
            if (v != null) {
                String masked = v.length() <= 8 ? "******"
                        : v.substring(0, Math.min(5, v.length() - 4)) + "******"
                                + v.substring(v.length() - 4);
                m.put("keyMask", masked);
            } else {
                m.put("keyMask", "******");
            }
            out.add(m);
        }
        return out;
    }

    /** 批量新增 key. POST /admin/ui/api/channels/{id}/keys body: ["sk-1","sk-2"] */
    @PostMapping(value = "/api/channels/{id}/keys", produces = MediaType.APPLICATION_JSON_VALUE)
    @ResponseBody
    public java.util.Map<String, Object> addKeys(@PathVariable("id") Long id,
                                                @RequestBody java.util.List<String> rawKeys) {
        java.util.List<Long> ids = adminService.addKeys(id, rawKeys == null ? java.util.List.of() : rawKeys);
        return java.util.Map.of("ok", true, "added", ids.size(), "ids", ids);
    }

    /** 删除单 key. DELETE /admin/ui/api/channels/{id}/keys/{keyId} */
    @org.springframework.web.bind.annotation.DeleteMapping(value = "/api/channels/{id}/keys/{keyId}",
            produces = MediaType.APPLICATION_JSON_VALUE)
    @ResponseBody
    public java.util.Map<String, Object> deleteKey(@PathVariable("id") Long id,
                                                   @PathVariable("keyId") Long keyId) {
        adminService.removeKey(keyId);
        return java.util.Map.of("ok", true);
    }

    /** 启用/禁用 key. POST /admin/ui/api/channels/{id}/keys/{keyId}/status body: {"enabled":true} */
    @PostMapping(value = "/api/channels/{id}/keys/{keyId}/status", produces = MediaType.APPLICATION_JSON_VALUE)
    @ResponseBody
    public java.util.Map<String, Object> setKeyStatus(@PathVariable("id") Long id,
                                                      @PathVariable("keyId") Long keyId,
                                                      @RequestBody java.util.Map<String, Object> body) {
        boolean enabled = Boolean.TRUE.equals(body == null ? null : body.get("enabled"));
        adminService.setKeyEnabled(keyId, enabled);
        return java.util.Map.of("ok", true, "enabled", enabled);
    }

    /** 清除单渠道熔断（渠道 + 全部 Key）. POST /api/channels/{id}/circuit/reset */
    @PostMapping(value = "/api/channels/{id}/circuit/reset", produces = MediaType.APPLICATION_JSON_VALUE)
    @ResponseBody
    public java.util.Map<String, Object> resetChannelCircuit(@PathVariable("id") Long id) {
        return adminService.resetChannelCircuit(id);
    }

    /** 全库清除熔断. POST /api/circuit/reset-all */
    @PostMapping(value = "/api/circuit/reset-all", produces = MediaType.APPLICATION_JSON_VALUE)
    @ResponseBody
    public java.util.Map<String, Object> resetAllCircuits() {
        return adminService.resetAllCircuits();
    }

    /** 复制按钮: 拉取完整 key 明文. GET /admin/ui/api/channels/{id}/keys/{keyId} */
    @GetMapping(value = "/api/channels/{id}/keys/{keyId}", produces = MediaType.APPLICATION_JSON_VALUE)
    @ResponseBody
    public ResponseEntity<java.util.Map<String, String>> getKeyValue(@PathVariable("id") Long id,
                                                                    @PathVariable("keyId") Long keyId) {
        String v = adminService.getChannelKeyValue(keyId);
        return v == null
                ? ResponseEntity.notFound().<java.util.Map<String, String>>build()
                : ResponseEntity.ok(java.util.Map.of("keyValue", v));
    }

    /**
     * 用量仪表盘数据 (JSON). GET /admin/ui/api/usage-dashboard
     * 供前端轮询实现实时刷新.
     */
    @GetMapping(value = "/api/usage-dashboard", produces = MediaType.APPLICATION_JSON_VALUE)
    @ResponseBody
    public Mono<Map<String, Object>> usageDashboard(@RequestParam(defaultValue = "today") String range) {
        return Mono.zip(
                adminService.aggregateByModel(range),
                adminService.aggregateByChannel(range),
                adminService.aggregateByDay(range),
                adminService.listChannels()
        ).map(tuple -> {
            List<UsageAggregate> byModel = tuple.getT1();
            List<UsageAggregate> byChannel = tuple.getT2();
            List<UsageAggregate> byDay = tuple.getT3();
            List<Channel> channels = tuple.getT4();

            Map<Long, String> channelNameMap = channels.stream()
                    .collect(Collectors.toMap(Channel::getId, Channel::getName));

            long totalRequests = byModel.stream().mapToLong(UsageAggregate::getRequestCount).sum();
            long totalTokens = byModel.stream().mapToLong(a -> a.getTotalTokens() == null ? 0 : a.getTotalTokens()).sum();
            long totalSuccess = byModel.stream().mapToLong(a -> a.getSuccessCount() == null ? 0 : a.getSuccessCount()).sum();
            double overallRate = totalRequests == 0 ? 0.0 : (double) totalSuccess / totalRequests;

            return Map.<String, Object>of(
                    "totalRequests", totalRequests,
                    "totalTokens", totalTokens,
                    "successRate", String.format("%.1f%%", overallRate * 100),
                    "byModel", byModel,
                    "byChannel", byChannel,
                    "byDay", byDay,
                    "channelNameMap", channelNameMap
            );
        });
    }

    @GetMapping(value = "/api/logs", produces = MediaType.APPLICATION_JSON_VALUE)
    @ResponseBody
    public Mono<ResponseEntity<Map<String, Object>>> logsData(
            @RequestParam(defaultValue = "100") int limit,
            @RequestParam(defaultValue = "0") int offset,
            @RequestParam(defaultValue = "today") String range,
            @RequestParam(required = false) Integer status,
            @RequestParam(required = false) Long channelId,
            @RequestParam(required = false) Integer isStreaming,
            @RequestParam(required = false) String model,
            @RequestParam(required = false) String logSource,
            ServerWebExchange exchange) {
        String key = LogQueryCache.buildKey(limit, offset, range, status, channelId, isStreaming, model, logSource);

        // ETag 检查：若与上轮摘要相同则 304 不传 body
        if (logQueryCache != null) {
            String ifNoneMatch = exchange.getRequest().getHeaders().getFirst(HttpHeaders.IF_NONE_MATCH);
            if (logQueryCache.etagMatch(ifNoneMatch, key)) {
                return Mono.just(ResponseEntity.status(HttpStatus.NOT_MODIFIED).build());
            }
        }

        Mono<Map<String, Object>> query = adminService.listLogsAdvanced(
                limit, offset, range, status, channelId, isStreaming, model, logSource);

        Mono<Map<String, Object>> result = logQueryCache != null
                ? logQueryCache.coalesce(key, exchange.getRequest().getHeaders().getFirst(HttpHeaders.IF_NONE_MATCH), query)
                : query;

        return result.map(body -> ResponseEntity.ok()
                .header(HttpHeaders.CACHE_CONTROL, "no-cache")
                .header(HttpHeaders.ETAG, computeBodyEtag(body))
                .body(body));
    }

    private static String computeBodyEtag(Map<String, Object> body) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            Object total = body.get("total");
            if (total != null) md.update(total.toString().getBytes(StandardCharsets.UTF_8));
            Object logs = body.get("logs");
            if (logs instanceof List<?> list && !list.isEmpty()) {
                Object first = list.getFirst();
                Object last = list.getLast();
                if (first instanceof Map<?, ?> fm) {
                    Object id = fm.get("id");
                    if (id != null) md.update(("f:" + id).getBytes(StandardCharsets.UTF_8));
                }
                if (last instanceof Map<?, ?> lm) {
                    Object id = lm.get("id");
                    if (id != null) md.update(("l:" + id).getBytes(StandardCharsets.UTF_8));
                }
                md.update(("c:" + list.size()).getBytes(StandardCharsets.UTF_8));
            }
            return '"' + HexFormat.of().formatHex(md.digest()).substring(0, 16) + '"';
        } catch (Exception e) {
            return "\"0\"";
        }
    }

    /**
     * 查询单条请求的 debug 日志（含上游原始请求/响应）. GET /admin/ui/api/debug-log/{logId}.
     * debug_log 是临时存储（默认 30 分钟），过期后被清理，前端需处理 unavailable.
     */
    @GetMapping(value = "/api/debug-log/{logId}", produces = MediaType.APPLICATION_JSON_VALUE)
    @ResponseBody
    public Mono<Map<String, Object>> debugLogData(@PathVariable Long logId) {
        return adminService.getDebugLog(logId);
    }

    @GetMapping(value = "/api/model-prices", produces = MediaType.APPLICATION_JSON_VALUE)
    @ResponseBody
    public Mono<Map<String, Object>> modelPrices(@RequestParam(defaultValue = "false") boolean refresh) {
        boolean cached = !refresh && modelPriceService.hasCachedCatalog();
        return modelPriceService.list(refresh).map(prices -> Map.<String, Object>of("prices", prices, "cached", cached));
    }

    /**
     * 测试渠道连通性. POST /admin/ui/api/channels/{id}/test  body: {model?, message?}.
     * 走渠道原生协议发真实请求, 返回全透明的请求/响应过程 (参考 ccLoad channel test).
     */
    @PostMapping(value = "/api/channels/{id}/test", produces = MediaType.APPLICATION_JSON_VALUE)
    @ResponseBody
    public Mono<Map<String, Object>> testChannel(@PathVariable Long id,
                                                 @RequestBody(required = false) Map<String, String> body) {
        String model = body != null ? body.get("model") : null;
        String message = body != null ? body.get("message") : null;
        return channelTestService.test(id, model, message);
    }

    @PostMapping(value = "/api/logs/clear", produces = MediaType.APPLICATION_JSON_VALUE)
    @ResponseBody
    public Mono<Map<String, Object>> clearRequestLogs() {
        return adminService.clearUsageLogs()
                .map(deleted -> Map.<String, Object>of("success", true, "deleted", deleted));
    }

    // ===== Settings =====

    @GetMapping("/settings")
    public String settings(Model model) {
        model.addAttribute("active", "settings");
        return "admin/settings";
    }

    @GetMapping(value = "/api/export", produces = MediaType.APPLICATION_JSON_VALUE)
    @ResponseBody
    public Mono<ResponseEntity<Map<String, Object>>> exportData(@RequestParam(defaultValue = "true") boolean channels,
                                                                 @RequestParam(defaultValue = "false") boolean logs,
                                                                 @RequestParam(defaultValue = "false") boolean settings,
                                                                 @RequestParam(defaultValue = "false") boolean tokens,
                                                                 @RequestParam(defaultValue = "true") boolean maskSecrets) {
        java.util.Set<String> sections = new java.util.LinkedHashSet<>();
        if (channels) sections.add("channels");
        if (logs) sections.add("logs");
        if (settings) sections.add("settings");
        if (tokens) sections.add("tokens");
        if (sections.isEmpty()) sections.add("channels");
        String filename = "prism-gate-export-"
                + java.time.LocalDateTime.now().format(java.time.format.DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss"))
                + ".json";
        return adminService.exportData(sections, maskSecrets)
                .map(body -> ResponseEntity.ok()
                        .header(HttpHeaders.CONTENT_DISPOSITION, "attachment; filename=\"" + filename + "\"")
                        .body(body));
    }

    @PostMapping(value = "/api/import", produces = MediaType.APPLICATION_JSON_VALUE)
    @ResponseBody
    public Mono<Map<String, Object>> importData(@RequestBody Map<String, Object> backup) {
        return adminService.importData(backup);
    }
    @GetMapping(value = "/api/settings", produces = MediaType.APPLICATION_JSON_VALUE)
    @ResponseBody
    public Mono<Map<String, String>> getSettings() {
        return adminService.getSettings();
    }

    @PostMapping(value = "/api/settings", produces = MediaType.APPLICATION_JSON_VALUE)
    @ResponseBody
    public Mono<Map<String, String>> updateSettings(@RequestBody Map<String, String> body) {
        return adminService.updateSettings(body);
    }
}
