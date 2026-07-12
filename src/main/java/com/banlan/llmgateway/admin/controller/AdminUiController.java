package com.banlan.llmgateway.admin.controller;

import com.banlan.llmgateway.admin.dto.UsageAggregate;
import com.banlan.llmgateway.infra.entity.Channel;
import com.banlan.llmgateway.infra.entity.ModelMapping;
import com.banlan.llmgateway.admin.service.AdminService;
import lombok.RequiredArgsConstructor;
import org.springframework.http.MediaType;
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

import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;

/**
 * 管理后台看板 (Thymeleaf 服务端渲染). /admin/ui 不鉴权 (内网用, 简历项目).
 * 页面: channels / users / usage.
 * 表单提交: /admin/ui/channels (POST 新增) 等, 复用看板路径 (已在 AuthFilter 白名单).
 */
@Controller
@RequestMapping("/admin/ui")
@RequiredArgsConstructor
public class AdminUiController {

    private final AdminService adminService;
    private final com.banlan.llmgateway.admin.service.ChannelTestService channelTestService;

    @GetMapping("/landing")
    public String landing() {
        return "redirect:/admin/ui";
    }

    @GetMapping
    public Mono<String> index(Model model) {
        return Mono.zip(
                adminService.listChannels(),
                adminService.listUsers()
        ).doOnNext(tuple -> {
            model.addAttribute("channels", tuple.getT1());
            model.addAttribute("users", tuple.getT2());
            model.addAttribute("active", "index");
        }).thenReturn("admin/index");
    }

    @GetMapping("/dashboard")
    public Mono<String> dashboard(Model model) {
        return Mono.zip(
                adminService.aggregateByModel(),
                adminService.aggregateByChannel(),
                adminService.aggregateByDay(),
                adminService.listChannels()
        ).doOnNext(tuple -> {
            List<UsageAggregate> byModel = tuple.getT1();
            List<UsageAggregate> byChannel = tuple.getT2();
            List<UsageAggregate> byDay = tuple.getT3();
            List<Channel> channels = tuple.getT4();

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
            model.addAttribute("channelNameMap", channelNameMap);
            model.addAttribute("channelNameByGroupKey", channelNameByGroupKey);
            model.addAttribute("channels", channels);
            model.addAttribute("totalRequests", totalRequests);
            model.addAttribute("totalTokens", totalTokens);
            model.addAttribute("successRate", overallRate);
            model.addAttribute("active", "dashboard");
        }).thenReturn("admin/dashboard");
    }

    @GetMapping("/channels")
    public Mono<String> channels(Model model) {
        return adminService.listChannels().doOnNext(channels -> {
            model.addAttribute("channels", channels);
            // 解析每个渠道的 models JSON 为 List<String>
            ObjectMapper mapper = new ObjectMapper();
            Map<Long, List<String>> channelModelsMap = new java.util.HashMap<>();
            for (Channel ch : channels) {
                if (ch.getModels() != null && !ch.getModels().isBlank()) {
                    try {
                        channelModelsMap.put(ch.getId(), mapper.readValue(ch.getModels(), new TypeReference<List<String>>() {}));
                    } catch (Exception ignored) {}
                }
            }
            model.addAttribute("channelModelsMap", channelModelsMap);
            model.addAttribute("active", "channels");
        }).thenReturn("admin/channels");
    }

    @GetMapping("/users")
    public Mono<String> users(Model model) {
        return adminService.listUsers().doOnNext(users -> {
            model.addAttribute("users", users);
            model.addAttribute("active", "users");
        }).thenReturn("admin/users");
    }

    @GetMapping("/usage")
    public Mono<String> usage(Model model) {
        return Mono.zip(
                adminService.aggregateByModel(),
                adminService.aggregateByChannel(),
                adminService.aggregateByDay(),
                adminService.listChannels()
        ).doOnNext(tuple -> {
            List<UsageAggregate> byModel = tuple.getT1();
            List<UsageAggregate> byChannel = tuple.getT2();
            List<UsageAggregate> byDay = tuple.getT3();
            List<Channel> channels = tuple.getT4();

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
            model.addAttribute("channelNameMap", channelNameMap);
            model.addAttribute("channelNameByGroupKey", channelNameByGroupKey);
            model.addAttribute("totalRequests", totalRequests);
            model.addAttribute("totalTokens", totalTokens);
            model.addAttribute("successRate", String.format("%.1f%%", overallRate * 100));
            model.addAttribute("active", "usage");
        }).thenReturn("admin/usage");
    }

    @GetMapping("/logs")
    public String logs() {
        return "admin/logs";
    }

    @GetMapping("/model-mapping")
    public Mono<String> modelMapping(Model model) {
        return Mono.zip(adminService.listModelMappings(), adminService.listChannels())
                .doOnNext(tuple -> {
                    List<ModelMapping> mappings = tuple.getT1();
                    List<Channel> channels = tuple.getT2();
                    Map<Long, String> channelNameMap = channels.stream()
                            .collect(Collectors.toMap(Channel::getId, Channel::getName));
                    long uniqueModelCount = mappings.stream()
                            .map(ModelMapping::getGatewayModel).distinct().count();
                    model.addAttribute("mappings", mappings);
                    model.addAttribute("channelNameMap", channelNameMap);
                    model.addAttribute("channels", channels);
                    model.addAttribute("uniqueModelCount", uniqueModelCount);
                    model.addAttribute("active", "model-mapping");
                }).thenReturn("admin/model-mapping");
    }

    // ===== 表单提交 (不鉴权, /admin/ui 在白名单) =====

    @PostMapping("/channels")
    public Mono<String> saveChannel(@ModelAttribute Channel channel,
                                     ServerWebExchange exchange) {
        // models 直接由 @ModelAttribute 从表单 name="models" 绑入 Channel.models；
        // modelMappingsJson 非 Channel 字段，须从 form body 读取（WebFlux 下 @RequestParam 不读 form body）。
        return exchange.getFormData().flatMap(formData -> {
            String modelMappingsJson = formData.getFirst("modelMappingsJson");
            return adminService.createChannel(channel)
                    .flatMap(savedChannel -> {
                        if (modelMappingsJson != null && !modelMappingsJson.isBlank()) {
                            return parseAndSaveMappings(savedChannel.getId(), modelMappingsJson);
                        }
                        return Mono.empty();
                    })
                    .thenReturn("redirect:/admin/ui/channels");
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
                    .thenReturn("redirect:/admin/ui/channels");
        });
    }

    @GetMapping("/channels/{id}/delete")
    public Mono<String> deleteChannel(@PathVariable Long id) {
        return adminService.deleteChannel(id).thenReturn("redirect:/admin/ui/channels");
    }

    @PostMapping("/users")
    public Mono<String> saveUser(@ModelAttribute com.banlan.llmgateway.infra.entity.AppUser user) {
        return adminService.createUser(user).thenReturn("redirect:/admin/ui/users");
    }

    @GetMapping("/users/{id}/delete")
    public Mono<String> deleteUser(@PathVariable Long id) {
        return adminService.deleteUser(id).thenReturn("redirect:/admin/ui/users");
    }

    // ===== Model Mapping 表单提交 =====

    @PostMapping("/model-mapping")
    public Mono<String> saveModelMapping(@ModelAttribute ModelMapping mapping) {
        return adminService.createModelMapping(mapping).thenReturn("redirect:/admin/ui/model-mapping");
    }

    @PostMapping("/model-mapping/{id}")
    public Mono<String> updateModelMapping(@PathVariable Long id, @ModelAttribute ModelMapping mapping) {
        return adminService.updateModelMapping(id, mapping).thenReturn("redirect:/admin/ui/model-mapping");
    }

    @GetMapping("/model-mapping/{id}/delete")
    public Mono<String> deleteModelMapping(@PathVariable Long id) {
        return adminService.deleteModelMapping(id).thenReturn("redirect:/admin/ui/model-mapping");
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
            // 解析失败不影响渠道保存, 只 log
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
                                                 @RequestParam(required = false) Long channelId) {
        return adminService.fetchUpstreamModels(channelId, baseUrl, apiKey, protocol)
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
     * 用量仪表盘数据 (JSON). GET /admin/ui/api/usage-dashboard
     * 供前端轮询实现实时刷新.
     */
    @GetMapping(value = "/api/usage-dashboard", produces = MediaType.APPLICATION_JSON_VALUE)
    @ResponseBody
    public Mono<Map<String, Object>> usageDashboard() {
        return Mono.zip(
                adminService.aggregateByModel(),
                adminService.aggregateByChannel(),
                adminService.aggregateByDay(),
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
    public Mono<Map<String, Object>> logsData(@RequestParam(defaultValue = "100") int limit,
                                              @RequestParam(defaultValue = "0") int offset,
                                              @RequestParam(defaultValue = "today") String range,
                                              @RequestParam(required = false) Integer status,
                                              @RequestParam(required = false) Long channelId,
                                              @RequestParam(required = false) Integer isStreaming,
                                              @RequestParam(required = false) String model,
                                              @RequestParam(required = false) String logSource) {
        return adminService.listLogsAdvanced(limit, offset, range, status, channelId, isStreaming, model, logSource);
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

    // ===== Settings =====

    @GetMapping("/settings")
    public String settings(Model model) {
        model.addAttribute("active", "settings");
        return "admin/settings";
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
