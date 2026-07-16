package com.banlan.llmgateway.admin.service;

import com.banlan.llmgateway.admin.dto.ModelPrice;
import com.fasterxml.jackson.databind.JsonNode;
import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import org.springframework.stereotype.Service;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Iterator;
import java.util.List;
import java.util.Map;

/** 控制台模型目录：拉取并缓存 models.dev 的完整服务商模型数据。 */
@Service
public class ModelPriceService {
    private static final String CATALOG_URL = "https://models.dev/api.json";
    private static final String CACHE_KEY = "catalog";

    private final WebClient webClient;
    private final Cache<String, List<ModelPrice>> cache = Caffeine.newBuilder()
            .expireAfterWrite(Duration.ofHours(1))
            .maximumSize(1)
            .build();

    public ModelPriceService(WebClient webClient) {
        this.webClient = webClient;
    }

    public Mono<List<ModelPrice>> list(boolean refresh) {
        List<ModelPrice> cached = refresh ? null : cache.getIfPresent(CACHE_KEY);
        if (cached != null) {
            return Mono.just(cached);
        }
        return webClient.get()
                .uri(CATALOG_URL)
                .retrieve()
                .bodyToMono(JsonNode.class)
                .map(ModelPriceService::parseCatalog)
                .doOnNext(prices -> cache.put(CACHE_KEY, prices));
    }

    public boolean hasCachedCatalog() {
        return cache.getIfPresent(CACHE_KEY) != null;
    }

    static List<ModelPrice> parseCatalog(JsonNode catalog) {
        List<ModelPrice> models = new ArrayList<>();
        if (catalog == null || !catalog.isObject()) {
            return models;
        }
        Iterator<Map.Entry<String, JsonNode>> providers = catalog.fields();
        while (providers.hasNext()) {
            Map.Entry<String, JsonNode> providerEntry = providers.next();
            String providerId = providerEntry.getKey();
            JsonNode provider = providerEntry.getValue();
            String providerName = text(provider, "name", providerId);
            JsonNode providerModels = provider.path("models");
            if (!providerModels.isObject()) {
                continue;
            }
            Iterator<Map.Entry<String, JsonNode>> modelEntries = providerModels.fields();
            while (modelEntries.hasNext()) {
                Map.Entry<String, JsonNode> modelEntry = modelEntries.next();
                JsonNode model = modelEntry.getValue();
                JsonNode cost = model.path("cost");
                models.add(new ModelPrice(
                        providerId,
                        providerName,
                        text(model, "id", modelEntry.getKey()),
                        text(model, "name", modelEntry.getKey()),
                        decimal(cost, "input"),
                        decimal(cost, "output"),
                        decimal(cost, "cache_read"),
                        decimal(cost, "cache_write"),
                        model.path("limit").path("context").canConvertToInt()
                                ? model.path("limit").path("context").intValue() : null
                ));
            }
        }
        models.sort(Comparator.comparing(ModelPrice::providerName, String.CASE_INSENSITIVE_ORDER)
                .thenComparing(ModelPrice::modelName, String.CASE_INSENSITIVE_ORDER));
        return List.copyOf(models);
    }

    private static String text(JsonNode node, String field, String fallback) {
        String value = node.path(field).asText();
        return value.isBlank() ? fallback : value;
    }

    private static Double decimal(JsonNode node, String field) {
        return node.path(field).isNumber() ? node.path(field).doubleValue() : null;
    }
}
