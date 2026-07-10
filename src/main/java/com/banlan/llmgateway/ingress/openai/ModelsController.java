package com.banlan.llmgateway.ingress.openai;

import com.banlan.llmgateway.infra.entity.ModelMapping;
import com.banlan.llmgateway.infra.mapper.ModelMappingMapper;
import com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.swagger.v3.oas.annotations.tags.Tag;
import lombok.RequiredArgsConstructor;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.util.List;

/**
 * OpenAI 兼容的模型列表端点. GET /v1/models
 * 返回网关已配置的所有对外模型名 (从 model_mapping 表读取).
 * 供客户端 (OpenAI SDK / curl) 查询可用模型.
 */
@Tag(name = "OpenAI Models", description = "OpenAI 兼容模型列表 (/v1/models)")
@RestController
@RequiredArgsConstructor
public class ModelsController {

    private final ModelMappingMapper modelMappingMapper;
    private final ObjectMapper objectMapper;

    @GetMapping(value = "/v1/models", produces = MediaType.APPLICATION_JSON_VALUE)
    public Mono<ResponseEntity<String>> listModels() {
        return Mono.fromCallable(() -> {
                    List<ModelMapping> mappings = modelMappingMapper.selectList(
                            new LambdaQueryWrapper<ModelMapping>()
                                    .eq(ModelMapping::getEnabled, 1)
                                    .select(ModelMapping::getGatewayModel)
                                    .groupBy(ModelMapping::getGatewayModel));
                    ObjectNode root = objectMapper.createObjectNode();
                    root.put("object", "list");
                    ArrayNode data = root.putArray("data");
                    for (ModelMapping m : mappings) {
                        ObjectNode model = objectMapper.createObjectNode();
                        model.put("id", m.getGatewayModel());
                        model.put("object", "model");
                        model.put("owned_by", "gateway");
                        data.add(model);
                    }
                    return objectMapper.writeValueAsString(root);
                })
                .subscribeOn(Schedulers.boundedElastic())
                .map(body -> ResponseEntity.ok().contentType(MediaType.APPLICATION_JSON).body(body));
    }
}
