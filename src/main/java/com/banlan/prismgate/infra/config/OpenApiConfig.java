package com.banlan.prismgate.infra.config;

import io.swagger.v3.oas.models.OpenAPI;
import io.swagger.v3.oas.models.info.Info;
import io.swagger.v3.oas.models.security.SecurityRequirement;
import io.swagger.v3.oas.models.security.SecurityScheme;
import io.swagger.v3.oas.models.Components;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * OpenAPI 3 文档配置 (springdoc).
 * Swagger UI: http://localhost:8080/swagger-ui.html
 * API docs: http://localhost:8080/v3/api-docs
 *
 * 配置全局 Bearer 鉴权 (所有接口都需 Authorization: Bearer <api_key>).
 */
@Configuration
public class OpenApiConfig {

    private static final String BEARER_AUTH = "bearerAuth";

    @Bean
    public OpenAPI openAPI() {
        return new OpenAPI()
                .info(new Info()
                        .title("PrismGate API")
                        .description("PrismGate：多协议 AI API 网关（OpenAI/Anthropic/Gemini/Responses 互转 + 管理后台）")
                        .version("0.0.1"))
                .components(new Components()
                        .addSecuritySchemes(BEARER_AUTH, new SecurityScheme()
                                .type(SecurityScheme.Type.HTTP)
                                .scheme("bearer")
                                .bearerFormat("API Key")
                                .description("Authorization: Bearer <api_key> (如 sk-gateway-root)")))
                .addSecurityItem(new SecurityRequirement().addList(BEARER_AUTH));
    }
}
