package com.banlan.prismgate.ingress.openai;

import com.banlan.prismgate.gateway.filter.AuthFilter;
import com.banlan.prismgate.infra.entity.AppUser;
import com.banlan.prismgate.infra.entity.Channel;
import com.banlan.prismgate.infra.entity.ModelMapping;
import com.banlan.prismgate.infra.mapper.AppUserMapper;
import com.banlan.prismgate.infra.mapper.ChannelMapper;
import com.banlan.prismgate.infra.mapper.ModelMappingMapper;
import com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.swagger.v3.oas.annotations.tags.Tag;
import lombok.RequiredArgsConstructor;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;

/** OpenAI 兼容模型列表；按当前令牌权限返回可实际调用的模型。 */
@Tag(name = "OpenAI Models", description = "OpenAI 兼容模型列表 (/v1/models)")
@RestController
@RequiredArgsConstructor
public class ModelsController {
    private final ModelMappingMapper modelMappingMapper;
    private final ChannelMapper channelMapper;
    private final AppUserMapper appUserMapper;
    private final ObjectMapper objectMapper;

    @GetMapping(value = "/v1/models", produces = MediaType.APPLICATION_JSON_VALUE)
    public Mono<ResponseEntity<String>> listModels(ServerWebExchange exchange) {
        Long userId = exchange.getAttribute(AuthFilter.USER_ID_ATTR);
        return Mono.fromCallable(() -> {
            AppUser user = userId == null ? null : appUserMapper.selectById(userId);
            Set<String> allowedModels = stringScope(user == null ? null : user.getAllowedModels());
            Set<Long> allowedChannels = longScope(user == null ? null : user.getAllowedChannelIds());
            Set<Long> existingChannelIds = channelMapper.selectList(null).stream()
                    .map(Channel::getId)
                    .filter(Objects::nonNull)
                    .collect(Collectors.toSet());
            List<ModelMapping> mappings = modelMappingMapper.selectList(new LambdaQueryWrapper<ModelMapping>()
                    .eq(ModelMapping::getEnabled, 1));
            ObjectNode root = objectMapper.createObjectNode();
            root.put("object", "list");
            ArrayNode data = root.putArray("data");
            mappings.stream()
                    .filter(mapping -> mapping.getChannelId() != null
                            && existingChannelIds.contains(mapping.getChannelId()))
                    .filter(mapping -> allowedModels.isEmpty() || allowedModels.contains(mapping.getGatewayModel()))
                    .filter(mapping -> allowedChannels.isEmpty() || allowedChannels.contains(mapping.getChannelId()))
                    .map(ModelMapping::getGatewayModel).filter(model -> model != null && !model.isBlank()).distinct().sorted()
                    .forEach(model -> { ObjectNode entry = data.addObject(); entry.put("id", model); entry.put("object", "model"); entry.put("owned_by", "gateway"); });
            return objectMapper.writeValueAsString(root);
        }).subscribeOn(Schedulers.boundedElastic()).map(body -> ResponseEntity.ok().contentType(MediaType.APPLICATION_JSON).body(body));
    }

    private Set<String> stringScope(String value) {
        if (value == null || value.isBlank()) return Set.of();
        try { return Set.copyOf(objectMapper.readValue(value, new TypeReference<List<String>>() {})); }
        catch (Exception ignored) { return Set.of(); }
    }
    private Set<Long> longScope(String value) {
        if (value == null || value.isBlank()) return Set.of();
        try { return Set.copyOf(objectMapper.readValue(value, new TypeReference<List<Long>>() {})); }
        catch (Exception ignored) { return Set.of(); }
    }
}